#!/usr/bin/env bash
# topic-list-messages.sh - Display all messages in a Kafka topic from the beginning
#
# Usage:
#   ./topic-list-messages.sh <topic>
# Example:
#   ./topic-list-messages.sh my-topic

set -euo pipefail

BOOTSTRAP_SERVERS="${KAFKA_BOOTSTRAP:-kafka1:9092,kafka2:9092,kafka3:9092}"
TOPIC="${1:-test-topic}"

KAFKA_BIN="/opt/kafka/bin"
CONTAINER="kafka-client"

echo "[*] Fetching all messages from topic '$TOPIC' (from beginning)..."
echo "---"

# Consume from beginning with a timeout so it exits automatically after reading all available messages
docker exec "$CONTAINER" "$KAFKA_BIN/kafka-console-consumer.sh" \
  --bootstrap-server "$BOOTSTRAP_SERVERS" \
  --topic "$TOPIC" \
  --from-beginning \
  --timeout-ms 5000 \
  --formatter-property print.key=true \
  --formatter-property print.timestamp=true \
  --formatter-property key.separator=" | " 2>/dev/null || true

echo "---"
echo "[✓] Done."
