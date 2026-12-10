#!/usr/bin/env bash
# reset.sh - Stop containers, remove volumes, then bring the cluster back up

set -euo pipefail

COMPOSE_FILE="$(dirname "$0")/docker-compose.yml"

echo "[*] Stopping and removing containers..."
docker compose -f "$COMPOSE_FILE" down

echo "[*] Removing named volumes..."
docker compose -f "$COMPOSE_FILE" down --volumes

echo "[*] Starting fresh cluster..."
docker compose -f "$COMPOSE_FILE" up -d

echo "[✓] Cluster reset complete. Brokers: kafka1:9092, kafka2:9092, kafka3:9092"
