# AGENTS.md

Context, architectural decisions, and critical cautions for AI coding agents working on this codebase.

---

## 1. System Architecture

* **Kafka Cluster**: 3-node Apache Kafka `4.3.1` running in **KRaft mode** (combined `broker,controller`, no ZooKeeper).
  * Node 1: `kafka1` (`10.0.0.11:9092`)
  * Node 2: `kafka2` (`10.0.0.12:9092`)
  * Node 3: `kafka3` (`10.0.0.13:9092`)
  * Data & properties mounted at `./node1/`, `./node2/`, `./node3/`.
* **RustFS Object Storage**: `rustfs/rustfs:latest` container (`10.0.0.20:9000`, Web UI `:9001`). Credentials: `rustfsrustfs` / `rustfsrustfs`. Auto-creates `kafka-backup` bucket and configures the local `rc` alias on startup via mounted `rustfs/entrypoint.sh`.
* **Kafka Connect**: Custom `Dockerfile.connect` container (`10.0.0.21:8083`) running Confluent S3 Sink Connector `12.1.3`.
* **Kafka Client**: Dedicated `apache/kafka:4.3.1` CLI container (`kafka-client`, `10.0.0.22`, running `sleep infinity`) used by all Kafka helper scripts so CLI operations keep working if any broker stops.

---

## 2. Critical Cautions & Gotchas

### Kafka 4.x Client & Connector Compatibility
* **Connector Version**: Must use Confluent S3 Connector version **`12.1.3` or newer**. Older versions (e.g. `10.5.7`) crash on Kafka 4.x with `NoSuchMethodError: org.apache.kafka.common.utils.Utils.join()` because Kafka 4.x removed legacy utility methods.
* **CLI Deprecations in Kafka 4.x**:
  * Use `--formatter-property` instead of `--property` for console formatters.
  * Use `--command-property` instead of `--consumer-property` for CLI consumer flags.

### RustFS & AWS SDK v2 (S3 Connector) Integration
* **`store.url` vs `s3.endpoint`**: The Confluent S3 Connector configuration **MUST use `"store.url": "http://rustfs:9000"`**. Do NOT use `s3.endpoint` (it is an invalid/ignored parameter in Confluent S3 connector).
* **`RUSTFS_SECRET_KEY` Minimum Length**: RustFS enforces at least 8 bytes for `RUSTFS_SECRET_KEY` (shorter values fail startup).
* **`rc` CLI Object Paths**: `rc object list --recursive` returns full keys relative to the bucket (e.g. `topics/<topic>/partition=0/...`), unlike `mc ls` which returned paths relative to the queried prefix. Pass `local/<bucket>/<key>` directly to `rc object show`.

---

## 3. Helper Script Inventory

| Script | Purpose |
|---|---|
| `up.sh` | Build (if needed) and start the Docker Compose cluster |
| `down.sh [-v]` | Stop and remove cluster containers (optionally remove volumes) |
| `reset.sh` | Tear down containers/volumes and restart fresh cluster |
| `topic-list.sh [--describe]` | List or describe Kafka topics |
| `topic-info.sh <topic>` | Inspect topic partitions, leaders, offsets, size, configs, and consumer lag |
| `topic-list-messages.sh <topic>` | Display all messages of a topic from beginning |
| `producer.sh <topic> [msg\|--interval [sec]]` | Interactive, single-message, piped, or interval timestamp producer |
| `producer-mock.sh <topic> <start> <end>` | Send sequence of mock messages (e.g., 1..100) |
| `consumer.sh <topic> [group]` | Consumer CLI |
| `backup.sh <topic> [--status\|--stop]` | Register or manage S3 Sink connector for a topic |
| `backup-lists.sh [topic]` | List backed-up JSON files in RustFS |
| `restore.sh <topic> <dest_topic>` | Replay RustFS backup files into a target topic |
