#!/usr/bin/env bash
# up.sh - Build (if needed) and start the Kafka + RustFS cluster
#
# Usage:
#   ./up.sh [docker compose up options...]
#   ./up.sh                  # start all services in background (builds missing images)
#   ./up.sh --build          # rebuild images before starting

set -euo pipefail

COMPOSE_FILE="$(dirname "$0")/docker-compose.yml"

echo "[*] Starting cluster..."
docker compose -f "$COMPOSE_FILE" up -d "$@"

echo "[ok] Cluster is up."
echo "     Kafka brokers : kafka1:9092, kafka2:9092, kafka3:9092 (host: 9092-9094)"
echo "     Kafka Connect : http://localhost:8083"
echo "     RustFS console: http://localhost:9001"
