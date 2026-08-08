# AGENTS.md

Context, architectural decisions, and critical cautions for AI coding agents working on this codebase.

---

## 1. System Architecture

* **Kafka Cluster**: 3-node Apache Kafka `4.3.1` running in **KRaft mode** (combined `broker,controller`, no ZooKeeper).
  * Node 1: `kafka1` (`10.0.0.11:9092`)
  * Node 2: `kafka2` (`10.0.0.12:9092`)
  * Node 3: `kafka3` (`10.0.0.13:9092`)
  * Data & properties mounted at `./node1/`, `./node2/`, `./node3/`.
* **MinIO Object Storage**: Custom `Dockerfile.minio` container (`10.0.0.20:9000`, Web UI `:9001`). Credentials: `miniominio` / `miniominio`. Auto-creates `kafka-backup` bucket on startup via `minio/entrypoint.sh`.
* **Kafka Connect**: Custom `Dockerfile.connect` container (`10.0.0.21:8083`) running Confluent S3 Sink Connector `12.1.3`.

---

## 2. Critical Cautions & Gotchas

### ⚠️ Kafka 4.x Client & Connector Compatibility
* **Connector Version**: Must use Confluent S3 Connector version **`12.1.3` or newer**. Older versions (e.g. `10.5.7`) crash on Kafka 4.x with `NoSuchMethodError: org.apache.kafka.common.utils.Utils.join()` because Kafka 4.x removed legacy utility methods.
* **CLI Deprecations in Kafka 4.x**:
  * Use `--formatter-property` instead of `--property` for console formatters.
  * Use `--command-property` instead of `--consumer-property` for CLI consumer flags.

### ⚠️ MinIO & AWS SDK v2 (S3 Connector) Integration
* **`store.url` vs `s3.endpoint`**: The Confluent S3 Connector configuration **MUST use `"store.url": "http://minio:9000"`**. Do NOT use `s3.endpoint` (it is an invalid/ignored parameter in Confluent S3 connector).
* **`MINIO_SERVER_URL` Env Var**: `MINIO_SERVER_URL: "http://minio:9000"` in `compose.yml` is **mandatory**. Without this, MinIO rejects multipart uploads from AWS SDK v2 with HTTP `301 PermanentRedirect` because it doesn't recognize `minio` as its canonical hostname.
* **`MINIO_SITE_REGION` Env Var**: Set to `us-east-1` in `compose.yml` to match `s3.region` in the connector config.

---

## 3. Helper Script Inventory

| Script | Purpose |
|---|---|
| `topic-list.sh [--describe]` | List or describe Kafka topics |
| `topic-list-messages.sh <topic>` | Display all messages of a topic from beginning |
| `producer.sh <topic> [msg]` | Interactive / single message producer |
| `producer-mock.sh <topic> <start> <end>` | Send sequence of mock messages (e.g., 1..100) |
| `consumer.sh <topic> [group]` | Consumer CLI |
| `backup.sh <topic> [--status\|--stop]` | Register or manage S3 Sink connector for a topic |
| `backup-list.sh [topic]` | List backed-up JSON files in MinIO |
| `restore.sh <topic> <dest_topic>` | Replay MinIO backup files into a target topic |
| `reset.sh` | Tear down containers/volumes and restart fresh cluster |
