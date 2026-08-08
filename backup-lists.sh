#!/usr/bin/env bash
# backup-lists.sh - List backed-up topic files stored in MinIO
#
# Usage:
#   ./backup-lists.sh           # list all backup files in MinIO
#   ./backup-lists.sh <topic>   # list backup files for a specific topic

set -euo pipefail

MINIO_CONTAINER="minio"
BUCKET="kafka-backup"
TOPIC="${1:-}"

if [[ -n "$TOPIC" ]]; then
  echo "[*] Backup files for topic '$TOPIC' in MinIO:"
  docker exec "$MINIO_CONTAINER" mc ls --recursive "local/$BUCKET/topics/$TOPIC/" 2>/dev/null || \
    echo "    (no files found — run ./backup.sh $TOPIC first and wait for messages to flush)"
else
  echo "[*] All backup files in MinIO bucket '$BUCKET':"
  docker exec "$MINIO_CONTAINER" mc ls --recursive "local/$BUCKET/" 2>/dev/null || \
    echo "    (no backup files found in bucket)"
fi
