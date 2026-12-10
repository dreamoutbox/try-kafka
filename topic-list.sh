#!/usr/bin/env bash
# topic-list.sh - List all topics in the Kafka cluster
#
# Usage:
#   ./topic-list.sh            # list all topic names
#   ./topic-list.sh --describe # list topics with detailed partition & replica info

set -euo pipefail

BOOTSTRAP_SERVERS="${KAFKA_BOOTSTRAP:-kafka1:9092,kafka2:9092,kafka3:9092}"
KAFKA_BIN="/opt/kafka/bin"
CONTAINER="kafka-client"

ACTION="${1:-}"

if [[ "$ACTION" == "--describe" ]]; then
  echo "[*] Describing all topics in Kafka cluster:"
  echo "---"
  docker exec "$CONTAINER" "$KAFKA_BIN/kafka-topics.sh" \
    --bootstrap-server "$BOOTSTRAP_SERVERS" \
    --describe
else
  echo "[*] Topics in Kafka cluster:"
  echo "---"
  docker exec "$CONTAINER" "$KAFKA_BIN/kafka-topics.sh" \
    --bootstrap-server "$BOOTSTRAP_SERVERS" \
    --list
fi
