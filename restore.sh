#!/usr/bin/env bash
# restore.sh - Restore a Kafka topic from MinIO backup files.
#
# The S3 Sink Connector writes one JSON object per line in files stored at:
#   kafka-backup/topics/<topic>/partition=<N>/<topic>+<N>+<offset>.json
#
# This script downloads those files using `mc` (inside the minio container)
# and replays each message value back to Kafka via kafka-console-producer.
#
# Usage:
#   ./restore.sh <topic>                     # restore 'topic' → same topic
#   ./restore.sh <topic> <dest-topic>        # restore into a different topic

set -euo pipefail

BOOTSTRAP="${KAFKA_BOOTSTRAP:-kafka1:9092,kafka2:9092,kafka3:9092}"
MINIO_CONTAINER="minio"
KAFKA_CONTAINER="kafka1"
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
FILE_COUNT=$(docker exec "$MINIO_CONTAINER" \
  mc ls --recursive "local/$BUCKET/topics/$TOPIC/" 2>/dev/null | wc -l || echo 0)

if [[ "$FILE_COUNT" -eq 0 ]]; then
  echo "[✗] No backup files found for topic '$TOPIC' in MinIO."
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

while IFS= read -r S3_PATH; do
  [[ -z "$S3_PATH" ]] && continue

  # Get number of lines in this file (= number of records)
  LINE_COUNT=$(docker exec "$MINIO_CONTAINER" \
    mc cat "local/$BUCKET/topics/$TOPIC/$S3_PATH" 2>/dev/null | wc -l)

  # Extract value field and pipe to producer
  docker exec "$MINIO_CONTAINER" \
    mc cat "local/$BUCKET/topics/$TOPIC/$S3_PATH" 2>/dev/null \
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
  echo "    ✓ $S3_PATH ($LINE_COUNT records)"

done < <(docker exec "$MINIO_CONTAINER" \
  mc ls --recursive "local/$BUCKET/topics/$TOPIC/" 2>/dev/null \
  | awk '{print $NF}')

echo ""
echo "[✓] Restore complete. Replayed ~$TOTAL messages into topic '$DEST'."
echo ""
echo "  Verify: ./consumer.sh $DEST restore-check --from-beginning"
