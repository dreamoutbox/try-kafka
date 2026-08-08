# Kafka Cluster with MinIO S3 Backup & Restore

3-node Apache Kafka 4.3.1 (KRaft mode) cluster using Kafka Connect and MinIO for continuous object storage backup & restore.

## Quick Start

```bash
docker compose up -d --build
```

## Available Scripts

| Script | Command | Description |
|---|---|---|
| **Topics** | `./topic-list.sh [--describe]` | List all topics or detailed partition info |
| | `./topic-list-messages.sh <topic>` | View all messages in a topic from beginning |
| **Messaging** | `./producer.sh <topic> [message]` | Interactive or single message producer |
| | `./producer-mock.sh <topic> <start> <end>` | Generate range of mock messages (e.g. 1 to 100) |
| | `./consumer.sh <topic> [group]` | Consume real-time topic messages |
| **Backup & Restore** | `./backup.sh <topic> [--status\|--stop]` | Register or manage S3 Sink backup connector |
| | `./backup-list.sh [topic]` | List backed-up JSON files in MinIO |
| | `./restore.sh <topic> <dest_topic>` | Replay MinIO backup files into a target topic |
| **Reset** | `./reset.sh` | Remove containers/volumes and start fresh |

---

## How to Test Backup & Restore

```bash
# 1. Enable backup for topic 'demo'
./backup.sh demo

# 2. Send 100 mock messages (triggers S3 Sink flush)
./producer-mock.sh demo 1 100

# 3. Verify backup connector status (should show RUNNING)
./backup.sh demo --status

# 4. View backed-up files in MinIO
./backup-list.sh demo
# Web UI: http://localhost:9001 (user: miniominio / password: miniominio)

# 5. Restore backup into a new topic 'demo-restored'
./restore.sh demo demo-restored

# 6. Verify messages in restored topic
./topic-list-messages.sh demo-restored
```
