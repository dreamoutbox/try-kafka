#!/bin/sh
# rustfs/entrypoint.sh
# Wraps the official RustFS entrypoint: starts RustFS in the background,
# waits until /health/ready responds, configures the local `rc` alias and
# ensures the kafka-backup bucket exists, then waits on the server process.

set -eu

BUCKET="${RUSTFS_DEFAULT_BUCKET:-kafka-backup}"
LOCAL_API_URL="http://127.0.0.1:9000"

echo "[rustfs] Starting RustFS server..."
/etc/rustfs/entrypoint.sh "$@" &
RUSTFS_PID=$!

# Forward container stop signals so `docker compose down` shuts down cleanly.
trap 'kill -TERM "$RUSTFS_PID" 2>/dev/null || true' TERM INT

echo "[rustfs] Waiting for API to become ready..."
until curl -fsS "$LOCAL_API_URL/health/ready" >/dev/null 2>&1; do
  if ! kill -0 "$RUSTFS_PID" 2>/dev/null; then
    echo "[rustfs] Server exited before becoming ready." >&2
    exit 1
  fi
  sleep 1
done

echo "[rustfs] Configuring local rc alias..."
rc alias set local "$LOCAL_API_URL" "$RUSTFS_ACCESS_KEY" "$RUSTFS_SECRET_KEY" >/dev/null

echo "[rustfs] Creating bucket: $BUCKET"
rc bucket create --ignore-existing "local/$BUCKET" >/dev/null

echo "[rustfs] Initialised."
echo "[rustfs]   Bucket : $BUCKET"
echo "[rustfs]   User   : $RUSTFS_ACCESS_KEY"
echo "[rustfs]   Console: http://localhost:9001"

wait "$RUSTFS_PID"
