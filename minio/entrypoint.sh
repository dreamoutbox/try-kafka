#!/bin/sh
# minio/entrypoint.sh
# Wraps the real MinIO binary: starts it in background, waits until the API
# is up, creates the kafka-backup bucket, then re-foregrounds the process.

set -e

echo "[minio] Starting MinIO server..."
/usr/bin/minio "$@" &
MINIO_PID=$!

# Poll until the S3 API responds (mc alias set is a lightweight probe).
echo "[minio] Waiting for API to become ready..."
until mc alias set local http://127.0.0.1:9000 \
        "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null 2>&1; do
  sleep 1
done

echo "[minio] Creating bucket: kafka-backup"
mc mb --ignore-existing local/kafka-backup

echo "[minio] ✓ Initialised."
echo "[minio]   Bucket : kafka-backup"
echo "[minio]   User   : $MINIO_ROOT_USER"
echo "[minio]   Console: http://localhost:9001"

# Hand control back to the MinIO server process so Docker tracks it.
wait $MINIO_PID
