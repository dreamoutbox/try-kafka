#!/usr/bin/env bash
# producer-mock.sh - Send a range of mock numbered messages to a Kafka topic
#
# Usage:
#   ./producer-mock.sh [topic] [start_num] [end_num]
# Example:
#   ./producer-mock.sh my-topic 1 100

set -euo pipefail

BOOTSTRAP_SERVERS="${KAFKA_BOOTSTRAP:-kafka1:9092,kafka2:9092,kafka3:9092}"
TOPIC="${1:-test-topic}"
START_NUM="${2:-1}"
END_NUM="${3:-100}"

KAFKA_BIN="/opt/kafka/bin"
CONTAINER="kafka-client"

# Create topic if it doesn't exist
echo "[*] Ensuring topic '$TOPIC' exists..."
docker exec "$CONTAINER" "$KAFKA_BIN/kafka-topics.sh" \
  --bootstrap-server "$BOOTSTRAP_SERVERS" \
  --create \
  --topic "$TOPIC" \
  --partitions 3 \
  --replication-factor 3 \
  --if-not-exists 2>/dev/null || true

echo "[*] Sending mock messages $START_NUM to $END_NUM to topic '$TOPIC'..."

seq "$START_NUM" "$END_NUM" | docker exec -i "$CONTAINER" "$KAFKA_BIN/kafka-console-producer.sh" \
  --bootstrap-server "$BOOTSTRAP_SERVERS" \
  --topic "$TOPIC"

echo "[✓] Sent $(( END_NUM - START_NUM + 1 )) messages ($START_NUM..$END_NUM) to '$TOPIC'."
