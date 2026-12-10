#!/usr/bin/env bash
# down.sh - Stop and remove the Kafka + RustFS cluster containers
#
# Usage:
#   ./down.sh [docker compose down options...]
#   ./down.sh            # stop containers, keep data volumes
#   ./down.sh -v         # stop containers and remove named volumes

set -euo pipefail

COMPOSE_FILE="$(dirname "$0")/docker-compose.yml"

echo "[*] Stopping cluster..."
docker compose -f "$COMPOSE_FILE" down "$@"

echo "[ok] Cluster stopped."
