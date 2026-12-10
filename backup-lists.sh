#!/usr/bin/env bash
# backup-lists.sh - List backed-up topic files stored in RustFS
#
# Usage:
#   ./backup-lists.sh           # list all backup files in RustFS
#   ./backup-lists.sh <topic>   # list backup files for a specific topic

set -euo pipefail

RUSTFS_CONTAINER="rustfs"
BUCKET="kafka-backup"
TOPIC="${1:-}"

if [[ -n "$TOPIC" ]]; then
  echo "[*] Backup files for topic '$TOPIC' in RustFS:"
  OUTPUT=$(docker exec "$RUSTFS_CONTAINER" rc object list --recursive "local/$BUCKET/topics/$TOPIC/" 2>/dev/null || true)
  if [[ -n "$OUTPUT" ]]; then
    echo "$OUTPUT"
  else
    echo "    (no files found — run ./backup.sh $TOPIC first and wait for messages to flush)"
  fi
else
  echo "[*] All backup files in RustFS bucket '$BUCKET':"
  OUTPUT=$(docker exec "$RUSTFS_CONTAINER" rc object list --recursive "local/$BUCKET/" 2>/dev/null || true)
  if [[ -n "$OUTPUT" ]]; then
    echo "$OUTPUT"
  else
    echo "    (no backup files found in bucket)"
  fi
fi
