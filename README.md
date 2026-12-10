# Kafka Cluster with RustFS S3 Backup & Restore

3-node Apache Kafka 4.3.1 (KRaft mode) cluster using Kafka Connect and RustFS for continuous object storage backup & restore.

## Quick Start

```bash
./up.sh
```

Stop the cluster:

```bash
./down.sh
```

## Available Scripts

| Script | Command | Description |
|---|---|---|
| **Cluster** | `./up.sh` | Build (if needed) and start all services in background |
| | `./down.sh [-v]` | Stop and remove containers (pass `-v` to also remove volumes) |
| | `./reset.sh` | Remove containers/volumes and start fresh |
| **Topics** | `./topic-list.sh [--describe]` | List all topics or detailed partition info |
| | `./topic-info.sh <topic>` | Inspect topic partitions, leaders, offsets, size, configs, and consumer lag |
| | `./topic-list-messages.sh <topic>` | View all messages in a topic from beginning |
| **Messaging** | `./producer.sh <topic> [message]` | Interactive or single message producer |
| | `./producer.sh [topic] --interval [sec]` | Continuously send ISO-8601 timestamps every N seconds (default: 1) |
| | `./producer-mock.sh <topic> <start> <end>` | Generate range of mock messages (e.g. 1 to 100) |
| | `./consumer.sh <topic> [group]` | Consume real-time topic messages |
| **Backup & Restore** | `./backup.sh <topic> [--status\|--stop]` | Register or manage S3 Sink backup connector |
| | `./backup-lists.sh [topic]` | List backed-up JSON files in RustFS |
| | `./restore.sh <topic> <dest_topic>` | Replay RustFS backup files into a target topic |

---

## How to Test Backup & Restore

```bash
# 1. Start the cluster
./up.sh

# 2. Enable backup for topic 'demo'
./backup.sh demo

# 3. Send 100 mock messages (triggers S3 Sink flush)
./producer-mock.sh demo 1 10

# 4. Verify backup connector status (should show RUNNING)
./backup.sh demo --status

# 5. View backed-up files in RustFS
./backup-lists.sh demo
# Web UI: http://localhost:9001 (user: rustfsrustfs / password: rustfsrustfs)

# 6. Restore backup into a new topic 'demo-restored'
./restore.sh demo demo-restored

# 7. Verify messages in restored topic
./topic-list-messages.sh demo-restored
```
