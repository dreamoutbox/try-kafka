#!/usr/bin/env bash
# consumer.sh - Consume messages from a Kafka topic
#
# Usage:
#   ./consumer.sh [topic] [group-id] [--from-beginning]
#   ./consumer.sh                              # consume from default topic, new messages only
#   ./consumer.sh my-topic                     # consume from 'my-topic', new messages only
#   ./consumer.sh my-topic my-group            # consume with specific consumer group
#   ./consumer.sh my-topic my-group --from-beginning  # replay all messages
#
# NOTE - Consumer groups & partition assignment:
#   When multiple consumers share the SAME group-id, Kafka divides the topic
#   partitions between them (load balancing). Each message goes to only ONE
#   consumer in the group. This is intentional for parallel processing.
#
#   To have EVERY consumer receive ALL messages (fan-out / broadcast),
#   use a DIFFERENT group-id per consumer instance:
#     Terminal 1: ./consumer.sh my-topic group-A
#     Terminal 2: ./consumer.sh my-topic group-B

set -euo pipefail

BOOTSTRAP_SERVERS="${KAFKA_BOOTSTRAP:-kafka1:9092,kafka2:9092,kafka3:9092}"
TOPIC="${1:-test-topic}"
GROUP_ID="${2:-consumer-group-1}"
FROM_BEGINNING="${3:-}"

KAFKA_BIN="/opt/kafka/bin"
CONTAINER="kafka-client"

EXTRA_ARGS=()
if [[ "$FROM_BEGINNING" == "--from-beginning" ]]; then
  EXTRA_ARGS+=("--from-beginning")
  echo "[*] Consuming ALL messages from topic '$TOPIC' (group: $GROUP_ID)..."
else
  echo "[*] Consuming NEW messages from topic '$TOPIC' (group: $GROUP_ID)..."
fi

echo "    Bootstrap: $BOOTSTRAP_SERVERS"
echo "    Press Ctrl+C to stop."
echo "    [TIP] Same group-id = partitions split across consumers (load balance)"
echo "    [TIP] Diff group-id = each consumer gets all messages (fan-out)"
echo "---"

docker exec -it "$CONTAINER" "$KAFKA_BIN/kafka-console-consumer.sh" \
  --bootstrap-server "$BOOTSTRAP_SERVERS" \
  --topic "$TOPIC" \
  --group "$GROUP_ID" \
  --formatter-property print.key=true \
  --formatter-property print.timestamp=true \
  --formatter-property key.separator=" | " \
  --command-property group.protocol=consumer \
  "${EXTRA_ARGS[@]}"
