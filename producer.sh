#!/usr/bin/env bash
# producer.sh - Send messages to a Kafka topic
#
# Usage:
#   ./producer.sh [topic] [message]
#   ./producer.sh                          # interactive mode on default topic
#   ./producer.sh my-topic "Hello Kafka"   # single message
#   echo "msg1\nmsg2" | ./producer.sh my-topic  # pipe messages

set -euo pipefail

BOOTSTRAP_SERVERS="${KAFKA_BOOTSTRAP:-kafka1:9092,kafka2:9092,kafka3:9092}"
TOPIC="${1:-test-topic}"
MESSAGE="${2:-}"

KAFKA_BIN="/opt/kafka/bin"
CONTAINER="kafka1"

# Create topic if it doesn't exist
echo "[*] Ensuring topic '$TOPIC' exists..."
docker exec "$CONTAINER" "$KAFKA_BIN/kafka-topics.sh" \
  --bootstrap-server "$BOOTSTRAP_SERVERS" \
  --create \
  --topic "$TOPIC" \
  --partitions 3 \
  --replication-factor 3 \
  --if-not-exists 2>/dev/null || true

if [[ -n "$MESSAGE" ]]; then
  # Single message mode
  echo "[*] Sending message to topic '$TOPIC'..."
  echo "$MESSAGE" | docker exec -i "$CONTAINER" "$KAFKA_BIN/kafka-console-producer.sh" \
    --bootstrap-server "$BOOTSTRAP_SERVERS" \
    --topic "$TOPIC"
  echo "[✓] Message sent: $MESSAGE"
elif ! [ -t 0 ]; then
  # Piped input mode
  echo "[*] Sending piped messages to topic '$TOPIC'..."
  docker exec -i "$CONTAINER" "$KAFKA_BIN/kafka-console-producer.sh" \
    --bootstrap-server "$BOOTSTRAP_SERVERS" \
    --topic "$TOPIC"
  echo "[✓] Done sending messages."
else
  # Interactive mode
  echo "[*] Entering interactive producer for topic '$TOPIC'."
  echo "    Type messages and press Enter to send. Ctrl+C or Ctrl+D to exit."
  echo "---"
  docker exec -it "$CONTAINER" "$KAFKA_BIN/kafka-console-producer.sh" \
    --bootstrap-server "$BOOTSTRAP_SERVERS" \
    --topic "$TOPIC"
fi
