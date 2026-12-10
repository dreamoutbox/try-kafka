#!/usr/bin/env bash
# backup.sh - Register (or manage) the Kafka Connect S3 Sink Connector
#             to continuously back up a topic to RustFS.
#
# Usage:
#   ./backup.sh <topic>               # start backup (register connector)
#   ./backup.sh <topic> --status      # check connector status
#   ./backup.sh <topic> --stop        # delete the connector (stop backup)
#   ./backup.sh --list                # list all active connectors

set -euo pipefail

CONNECT_URL="${KAFKA_CONNECT_URL:-http://localhost:8083}"

TOPIC="${1:-}"
ACTION="${2:-start}"

# ── helpers ────────────────────────────────────────────────────────────────────
pretty_json() {
  python3 -m json.tool 2>/dev/null || cat
}

# ── --list shortcut ────────────────────────────────────────────────────────────
if [[ "${TOPIC}" == "--list" ]]; then
  echo "[*] Active connectors on $CONNECT_URL:"
  curl -s "$CONNECT_URL/connectors" | pretty_json
  exit 0
fi

if [[ -z "$TOPIC" ]]; then
  echo "Usage: $0 <topic> [--status|--stop]"
  exit 1
fi

CONNECTOR_NAME="s3-sink-${TOPIC}"

# ── status / stop ──────────────────────────────────────────────────────────────
case "${ACTION}" in
  --status)
    echo "[*] Status of connector: $CONNECTOR_NAME"
    curl -s "$CONNECT_URL/connectors/$CONNECTOR_NAME/status" | pretty_json
    exit 0
    ;;
  --stop)
    echo "[*] Deleting connector: $CONNECTOR_NAME"
    curl -s -X DELETE "$CONNECT_URL/connectors/$CONNECTOR_NAME"
    echo ""
    echo "[✓] Connector deleted — backup stopped."
    exit 0
    ;;
esac

# ── register sink connector ────────────────────────────────────────────────────
echo "[*] Registering S3 Sink Connector"
echo "    Connector : $CONNECTOR_NAME"
echo "    Topic     : $TOPIC"
echo "    Bucket    : kafka-backup  (RustFS at http://rustfs:9000)"

HTTP_CODE=$(curl -s -o /tmp/backup-resp.json -w "%{http_code}" \
  -X POST "$CONNECT_URL/connectors" \
  -H "Content-Type: application/json" \
  -d "$(cat <<EOF
{
  "name": "$CONNECTOR_NAME",
  "config": {
    "connector.class":               "io.confluent.connect.s3.S3SinkConnector",
    "tasks.max":                     "3",
    "topics":                        "$TOPIC",

    "s3.region":                     "us-east-1",
    "s3.bucket.name":                "kafka-backup",
    "store.url":                     "http://rustfs:9000",
    "s3.path.style.access.enabled":  "true",
    "s3.part.size":                  "5242880",
    "s3.ssea.name":                  "",
    "aws.access.key.id":             "rustfsrustfs",
    "aws.secret.access.key":         "rustfsrustfs",

    "storage.class":  "io.confluent.connect.s3.storage.S3Storage",
    "format.class":   "io.confluent.connect.s3.format.json.JsonFormat",

    "flush.size":                    "100",
    "rotate.interval.ms":            "60000",
    "rotate.schedule.interval.ms":   "3600000",

    "key.converter":                 "org.apache.kafka.connect.storage.StringConverter",
    "value.converter":               "org.apache.kafka.connect.storage.StringConverter",

    "locale":                        "en_US",
    "timezone":                      "UTC",
    "timestamp.extractor":           "Wallclock"
  }
}
EOF
)")

case "$HTTP_CODE" in
  201|200)
    echo "[✓] Connector registered. Backup is now running."
    echo ""
    echo "    Messages from '$TOPIC' are continuously sinked to:"
    echo "    RustFS -> kafka-backup/topics/$TOPIC/..."
    echo ""
    echo "  Check status  : ./backup.sh $TOPIC --status"
    echo "  Stop backup   : ./backup.sh $TOPIC --stop"
    echo "  RustFS console: http://localhost:9001  (user: rustfsrustfs)"
    ;;
  409)
    echo "[!] Connector '$CONNECTOR_NAME' already exists."
    echo "    ./backup.sh $TOPIC --status   to check"
    echo "    ./backup.sh $TOPIC --stop     to delete and recreate"
    ;;
  *)
    echo "[✗] Failed to register connector (HTTP $HTTP_CODE):"
    cat /tmp/backup-resp.json | pretty_json
    exit 1
    ;;
esac
