#!/usr/bin/env bash
# restore.sh - Restore a Kafka topic from RustFS backup files.
#
# The S3 Sink Connector writes one JSON object per line in files stored at:
#   kafka-backup/topics/<topic>/partition=<N>/<topic>+<N>+<offset>.json
#
# This script downloads those files using `rc` (inside the rustfs container)
# and replays each message value back to Kafka via kafka-console-producer.
#
# Usage:
#   ./restore.sh <topic>                     # restore 'topic' → same topic
#   ./restore.sh <topic> <dest-topic>        # restore into a different topic

set -euo pipefail

BOOTSTRAP="${KAFKA_BOOTSTRAP:-kafka1:9092,kafka2:9092,kafka3:9092}"
RUSTFS_CONTAINER="rustfs"
KAFKA_CONTAINER="kafka-client"
KAFKA_BIN="/opt/kafka/bin"
BUCKET="kafka-backup"

TOPIC="${1:-}"
DEST="${2:-}"

if [[ -z "$TOPIC" ]]; then
  echo "Usage: $0 <topic> [<dest-topic>]"
  exit 1
fi

# Default destination = same topic name
[[ -z "$DEST" ]] && DEST="$TOPIC"

# Warn if restoring in-place
if [[ "$DEST" == "$TOPIC" ]]; then
  echo "[!] WARNING: Restoring into the same topic '$TOPIC'."
  echo "    This will produce duplicate messages if the topic already has data."
  echo "    Tip: $0 $TOPIC ${TOPIC}-restored"
  echo ""
  read -rp "    Continue anyway? [y/N] " CONFIRM
  [[ "$CONFIRM" =~ ^[Yy]$ ]] || { echo "Aborted."; exit 0; }
fi

# ── check backup files exist ───────────────────────────────────────────────────
list_backup_keys() {
  docker exec "$RUSTFS_CONTAINER" \
    rc object list --recursive "local/$BUCKET/topics/$TOPIC/" 2>/dev/null \
    | awk 'NF && $NF !~ /\/$/ {print $NF}'
}

FILE_COUNT=$(list_backup_keys | wc -l)

if [[ "$FILE_COUNT" -eq 0 ]]; then
  echo "[x] No backup files found for topic '$TOPIC' in RustFS."
  echo "    Run './backup.sh $TOPIC' first and wait for messages to flush."
  echo "    (S3 Sink flushes after 100 messages or 60 seconds, whichever first)"
  exit 1
fi

echo "[*] Found $FILE_COUNT backup file(s) for topic '$TOPIC'."
echo "    Restoring into topic: $DEST"
echo ""

# ── create destination topic if needed ────────────────────────────────────────
echo "[*] Ensuring destination topic '$DEST' exists..."
docker exec "$KAFKA_CONTAINER" "$KAFKA_BIN/kafka-topics.sh" \
  --bootstrap-server "$BOOTSTRAP" \
  --create --topic "$DEST" \
  --partitions 3 --replication-factor 3 \
  --if-not-exists 2>/dev/null || true

# ── download files and replay ──────────────────────────────────────────────────
# The S3 Sink with StringConverter + JsonFormat writes records as JSON objects:
# {"value": "message text"}
# We extract the "value" field with python3 and pipe to the producer.

echo "[*] Replaying messages..."
TOTAL=0

while IFS= read -r S3_KEY; do
  [[ -z "$S3_KEY" ]] && continue

  # Get number of lines in this file (= number of records)
  LINE_COUNT=$(docker exec "$RUSTFS_CONTAINER" \
    rc object show "local/$BUCKET/$S3_KEY" 2>/dev/null | wc -l)

  # Extract value field and pipe to producer
  docker exec "$RUSTFS_CONTAINER" \
    rc object show "local/$BUCKET/$S3_KEY" 2>/dev/null \
  | python3 -c "
import sys, json
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    try:
        obj = json.loads(line)
        if isinstance(obj, dict):
            print(obj.get('value', line))
        else:
            print(obj)
    except Exception:
        print(line)
" \
  | docker exec -i "$KAFKA_CONTAINER" "$KAFKA_BIN/kafka-console-producer.sh" \
      --bootstrap-server "$BOOTSTRAP" \
      --topic "$DEST"

  TOTAL=$((TOTAL + LINE_COUNT))
  echo "    [ok] $S3_KEY ($LINE_COUNT records)"

done < <(list_backup_keys)

echo ""
echo "[✓] Restore complete. Replayed ~$TOTAL messages into topic '$DEST'."
echo ""
echo "  Verify: ./consumer.sh $DEST restore-check --from-beginning"
