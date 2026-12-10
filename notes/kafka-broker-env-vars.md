# Kafka Broker Environment Variables Reference

Reference for the broker environment variables configured in `docker-compose.yml` (lines 39-66) for this 3-node Apache Kafka 4.3.1 KRaft cluster, including recommended values for both this local setup and production.

---

## Quick Reference

### `CLUSTER_ID`
- **Current Value**: `"MkU3OEVBNTcwNTJENDM2Qk"`
- **Recommended (3-node Local / Prod)**: Fresh base64 UUID per cluster

### `KAFKA_HEAP_OPTS`
- **Current Value**: `"-Xms256M -Xmx512M"`
- **Recommended (3-node Local / Prod)**: Local (1 GB container): `-Xms256M -Xmx512M` / Prod: `-Xms4G -Xmx6G`

### `KAFKA_NODE_ID`
- **Current Value**: `1` (2, 3 per node)
- **Recommended (3-node Local / Prod)**: Unique positive integer per node (`1`, `2`, `3`, ...)

### `KAFKA_PROCESS_ROLES`
- **Current Value**: `broker,controller`
- **Recommended (3-node Local / Prod)**: Local: `broker,controller` / Prod: separate `broker` and `controller` nodes

### `KAFKA_LISTENERS`
- **Current Value**: `PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093`
- **Recommended (3-node Local / Prod)**: Bind `0.0.0.0` (or private NIC); add `SASL_SSL` in prod

### `KAFKA_ADVERTISED_LISTENERS`
- **Current Value**: `PLAINTEXT://kafka1:9092`
- **Recommended (3-node Local / Prod)**: Reachable DNS name/IP of that specific broker (never `0.0.0.0`)

### `KAFKA_LISTENER_SECURITY_PROTOCOL_MAP`
- **Current Value**: `PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT`
- **Recommended (3-node Local / Prod)**: Local: `PLAINTEXT` / Prod: `SASL_SSL` (or `SSL`) for all listeners

### `KAFKA_CONTROLLER_LISTENER_NAMES`
- **Current Value**: `CONTROLLER`
- **Recommended (3-node Local / Prod)**: Dedicated listener name (`CONTROLLER`)

### `KAFKA_INTER_BROKER_LISTENER_NAME`
- **Current Value**: `PLAINTEXT`
- **Recommended (3-node Local / Prod)**: Dedicated internal listener (`INTERNAL` or `PLAINTEXT`)

### `KAFKA_CONTROLLER_QUORUM_VOTERS`
- **Current Value**: `1@kafka1:9093,2@kafka2:9093,3@kafka3:9093`
- **Recommended (3-node Local / Prod)**: Odd number of voters: 3 (tolerate 1 down) or 5 (tolerate 2 down)

### `KAFKA_LOG_DIRS`
- **Current Value**: `/var/lib/kafka/data`
- **Recommended (3-node Local / Prod)**: Persistent mounted volume path(s); comma-separated disks in prod

### `KAFKA_NUM_PARTITIONS`
- **Current Value**: `3`
- **Recommended (3-node Local / Prod)**: Match broker count (or expected max consumer parallelism)

### `KAFKA_DEFAULT_REPLICATION_FACTOR`
- **Current Value**: `3`
- **Recommended (3-node Local / Prod)**: `3` (for 3+ broker clusters)

### `KAFKA_MIN_INSYNC_REPLICAS`
- **Current Value**: `2`
- **Recommended (3-node Local / Prod)**: `RF - 1` (`2` when `RF = 3`)

### `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR`
- **Current Value**: `3`
- **Recommended (3-node Local / Prod)**: `3` (match `KAFKA_DEFAULT_REPLICATION_FACTOR`)

### `KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR`
- **Current Value**: `3`
- **Recommended (3-node Local / Prod)**: `3` (match `KAFKA_DEFAULT_REPLICATION_FACTOR`)

### `KAFKA_TRANSACTION_STATE_LOG_MIN_ISR`
- **Current Value**: `2`
- **Recommended (3-node Local / Prod)**: `2` (match `KAFKA_MIN_INSYNC_REPLICAS`)

---

## 1. Cluster Identity & Runtime

### `CLUSTER_ID`
- **Meaning**: Globally unique 22-character base64 UUID that identifies the KRaft cluster. Every broker and controller in the same cluster must share the exact same value.
- **Recommended**: Generate one unique ID per cluster with:
  ```bash
  docker run --rm apache/kafka:4.3.1 /opt/kafka/bin/kafka-storage.sh random-uuid
  ```
- **Why**: Prevents a node or stale disk volume from accidentally joining the wrong cluster and corrupting metadata.

### `KAFKA_HEAP_OPTS`
- **Meaning**: JVM heap sizing flags (`-Xms` initial heap, `-Xmx` max heap) passed to the Kafka broker process.
- **Recommended**:
  - **Local (1 GB container limit)**: `"-Xms256M -Xmx512M"` (or `"-Xms512M -Xmx512M"` for stable allocation).
  - **Production**: `"-Xms4G -Xmx6G"` (typically 4-6 GB even on hosts with 32-64 GB RAM).
- **Why**:
  - The default in `kafka-server-start.sh` is `-Xmx1G -Xms1G`, which leaves zero room for JVM off-heap memory (metaspace, thread stacks, direct buffers, code cache) inside a 1 GB container and causes Linux OOM kills (exit 137).
  - Kafka relies heavily on the **OS page cache** (not the JVM heap) for zero-copy disk I/O. Keeping the JVM heap modest avoids long GC pauses while giving the OS maximum RAM for page cache.

### `KAFKA_NODE_ID`
- **Meaning**: Maps to `node.id`. Unique integer identifier for this node across both broker and controller roles in KRaft mode.
- **Recommended**: Sequential positive integers (`1`, `2`, `3`, ...), unique per node and matching the IDs in `KAFKA_CONTROLLER_QUORUM_VOTERS`.
- **Why**: KRaft Raft voting, partition leader election, and replica assignments all key off `node.id`. Duplicate IDs cause startup failure or quorum corruption.

### `KAFKA_PROCESS_ROLES`
- **Meaning**: Maps to `process.roles`. Defines whether the node acts as a `broker` (serves client produce/consume traffic), a `controller` (runs the KRaft metadata Raft quorum), or both (`broker,controller` combined mode).
- **Recommended**:
  - **Local / dev**: `broker,controller` (keeps container count minimal at 3 nodes).
  - **Production**: Separate roles — dedicated `controller` nodes (3 or 5 lightweight nodes) and dedicated `broker` nodes.
- **Why**: In production, isolating controllers prevents heavy client traffic, GC pauses, or disk I/O spikes on brokers from destabilizing KRaft Raft heartbeats and elections.

---

## 2. Networking & Listeners

### `KAFKA_LISTENERS`
- **Meaning**: Maps to `listeners`. Comma-separated list of `<NAME>://<bind-host>:<port>` sockets the broker binds to inside the container/host.
- **Recommended**: `PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093` (in prod, bind to the private interface or `0.0.0.0` using TLS listener names).
- **Why**:
  - Binding `0.0.0.0` accepts connections on all container interfaces (Docker bridge network + loopback).
  - Separating client/broker traffic (`:9092`) from controller Raft traffic (`:9093`) keeps metadata consensus isolated from client connections.

### `KAFKA_ADVERTISED_LISTENERS`
- **Meaning**: Maps to `advertised.listeners`. The address(es) returned in metadata responses so clients and other brokers know how to connect directly to this broker after initial bootstrap.
- **Recommended**: `PLAINTEXT://<reachable-host>:<port>` (e.g. `PLAINTEXT://kafka1:9092` for Docker-internal clients). Never set this to `0.0.0.0`, and never include the `CONTROLLER` listener here.
- **Why**:
  - Clients bootstrap against any broker, then immediately reconnect to the exact host/port advertised for each partition's leader. If a broker advertises `localhost` or `0.0.0.0`, remote clients cannot reach it.
  - Omitting `CONTROLLER` prevents clients from attempting to connect to the internal Raft port.

### `KAFKA_LISTENER_SECURITY_PROTOCOL_MAP`
- **Meaning**: Maps to `listener.security.protocol.map`. Associates each custom listener name with a wire security protocol (`PLAINTEXT`, `SSL`, `SASL_PLAINTEXT`, or `SASL_SSL`).
- **Recommended**:
  - **Local / dev**: `PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT`
  - **Production**: `INTERNAL:SASL_SSL,CLIENT:SASL_SSL,CONTROLLER:SASL_SSL` (or `SSL` with mTLS).
- **Why**: Kafka requires every named listener in `KAFKA_LISTENERS` to have an explicit security protocol mapping. `PLAINTEXT` avoids certificate setup locally; `SASL_SSL` enforces encryption in transit and authentication in production.

### `KAFKA_CONTROLLER_LISTENER_NAMES`
- **Meaning**: Maps to `controller.listener.names`. Tells Kafka which listener name(s) handle KRaft controller Raft communication.
- **Recommended**: `CONTROLLER` (must match the controller listener name in `KAFKA_LISTENERS` and `KAFKA_LISTENER_SECURITY_PROTOCOL_MAP`).
- **Why**: Ensures Raft RPCs only travel over the dedicated controller port (`:9093`) and never mix with client traffic.

### `KAFKA_INTER_BROKER_LISTENER_NAME`
- **Meaning**: Maps to `inter.broker.listener.name`. Specifies which listener brokers use to replicate partition data between each other.
- **Recommended**:
  - **Local / dev**: `PLAINTEXT`
  - **Production**: A dedicated internal listener (e.g., `INTERNAL`) separate from the external client listener.
- **Why**: Separates internal replication traffic (and its ACLs/network path) from external client traffic in multi-network deployments, while remaining simple on a single Docker bridge network locally.

---

## 3. KRaft Quorum & Storage

### `KAFKA_CONTROLLER_QUORUM_VOTERS`
- **Meaning**: Maps to `controller.quorum.voters`. Static list of `<node-id>@<host>:<controller-port>` entries defining the KRaft Raft voting set.
- **Recommended**: An **odd** number of voters:
  - **3 voters** (`1@kafka1:9093,2@kafka2:9093,3@kafka3:9093`): tolerates 1 node failure (quorum = 2).
  - **5 voters**: tolerates 2 simultaneous node failures (quorum = 3).
- **Why**: Raft requires a strict majority (`floor(N / 2) + 1`). Even counts (e.g., 4 nodes -> quorum 3, still only tolerates 1 failure) add latency and cost without improving fault tolerance over the next lower odd number.

### `KAFKA_LOG_DIRS`
- **Meaning**: Maps to `log.dirs`. Comma-separated directory path(s) where Kafka stores partition log segments and KRaft metadata snapshots.
- **Recommended**: `/var/lib/kafka/data` backed by a persistent Docker named volume (in prod, multiple dedicated local SSD/NVMe mount points, e.g. `/data/disk1,/data/disk2`).
- **Why**: Storing logs on a persistent volume prevents data loss across container restarts/recreations. Using dedicated disks in prod avoids I/O contention with the OS and allows Kafka to parallelize writes across drives.

---

## 4. Replication & Durability

### `KAFKA_NUM_PARTITIONS`
- **Meaning**: Maps to `num.partitions`. Default partition count for auto-created topics (or topics created without an explicit `--partitions` flag).
- **Recommended**: `3` for a 3-broker cluster (or a multiple of broker count sized for expected consumer parallelism).
- **Why**: Partitions are the unit of parallelism and leader distribution in Kafka. Having at least 1 partition per broker lets all 3 brokers share leader load and allows up to 3 consumers in a group to consume in parallel.

### `KAFKA_DEFAULT_REPLICATION_FACTOR`
- **Meaning**: Maps to `default.replication.factor`. Default number of copies of each partition maintained across different brokers.
- **Recommended**: `3` (for any cluster with 3+ brokers).
- **Why**: `RF = 3` is the industry standard balance between durability, availability, and storage cost:
  - `RF = 1` loses data/availability on any single broker failure.
  - `RF = 2` with `min.insync.replicas = 2` stops accepting writes if a single broker goes down (no availability during maintenance/failure); with `min.insync.replicas = 1`, it risks data loss.
  - `RF = 3` paired with `min.insync.replicas = 2` allows **1 broker to be down** while keeping both writes available and every committed message stored on at least 2 brokers.

### `KAFKA_MIN_INSYNC_REPLICAS`
- **Meaning**: Maps to `min.insync.replicas`. Minimum number of replicas that must be in sync (ISR) and acknowledge a write when a producer sends with `acks=all` (the default for idempotent producers in Kafka 4.x).
- **Recommended**: `2` (generally `RF - 1` when `RF = 3`).
- **Why**:
  - Guarantees every acknowledged write exists on at least 2 brokers before returning success (survives 1 broker losing its disk).
  - Still allows 1 broker to go offline for rolling upgrades or unexpected crashes without halting writes (2 of 3 remain in sync).
  - Setting it to `3` (`== RF`) would block all writes the moment any single broker restarts; setting it to `1` risks losing acknowledged writes if the leader fails before replicating.

### `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR`
- **Meaning**: Maps to `offsets.topic.replication.factor`. Replication factor for the internal `__consumer_offsets` topic, which stores consumer group state and committed offsets.
- **Recommended**: `3` (match `KAFKA_DEFAULT_REPLICATION_FACTOR`; never leave at `1` in multi-broker clusters).
- **Why**: If `__consumer_offsets` only had 1 replica and that broker stopped, consumer groups could not rebalance or commit offsets even though user topics remained replicated. `RF = 3` ensures consumer group coordinators can fail over when a broker goes down.

### `KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR`
- **Meaning**: Maps to `transaction.state.log.replication.factor`. Replication factor for the internal `__transaction_state` topic used by transactional producers (exactly-once semantics / EOS).
- **Recommended**: `3` (match `KAFKA_DEFAULT_REPLICATION_FACTOR`).
- **Why**: Keeps transaction coordinator state highly available across broker failures so transactional producers and Kafka Connect EOS workflows do not stall if a broker stops.

### `KAFKA_TRANSACTION_STATE_LOG_MIN_ISR`
- **Meaning**: Maps to `transaction.state.log.min.isr`. Minimum in-sync replicas required to commit state updates to `__transaction_state`.
- **Recommended**: `2` (match `KAFKA_MIN_INSYNC_REPLICAS`, i.e. `RF - 1`).
- **Why**: Same trade-off as `KAFKA_MIN_INSYNC_REPLICAS`: ensures transaction state is durable on at least 2 brokers while still tolerating 1 broker offline without blocking transactional writes.
