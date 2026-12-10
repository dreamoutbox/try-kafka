# KRaft Quorum and Broker Failover Behavior

Notes on how this 3-node Apache Kafka 4.3.1 (KRaft) cluster behaves when brokers are stopped, based on the configuration in `docker-compose.yml`.

## Cluster Configuration (`docker-compose.yml`)

- **KRaft voters**: `1@kafka1:9093,2@kafka2:9093,3@kafka3:9093` (3 nodes)
- **Replication factor**: `KAFKA_DEFAULT_REPLICATION_FACTOR: 3`
- **Minimum in-sync replicas**: `KAFKA_MIN_INSYNC_REPLICAS: 2`
- **Offsets topic replication**: `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3`

## Why Stopping 2 of 3 Nodes Halts Operations

Stopping both `kafka1` and `kafka2` (leaving only `kafka3`) breaks two separate requirements simultaneously:

1. **KRaft controller quorum lost**
   - Raft requires a strict majority of voters: `floor(N / 2) + 1`.
   - For a 3-node cluster, quorum is **2 nodes** (tolerates at most **1** node failure).
   - With only 1 of 3 controllers alive, no controller leader can be elected. All metadata operations freeze: no partition leader elections, no ISR updates, no topic changes, and no consumer group coordinator failover.

2. **In-sync replicas below minimum (`min.insync.replicas=2`)**
   - Idempotent producers (`enable.idempotence=true`, `acks=all`, default in Kafka 4.x) require at least 2 in-sync replicas to acknowledge a write.
   - Even for partitions where `kafka3` was already the leader, writes cannot commit with only 1 broker up.

## Observed Errors When 2 of 3 Nodes Are Down

### Producer: `OUT_OF_ORDER_SEQUENCE_NUMBER` / `OutOfOrderSequenceException`
- `kafka-console-producer.sh` sends batches with monotonic sequence numbers (idempotent producer).
- When brokers go down and in-flight batches fail or exhaust the console producer's small retry limit, subsequent batches arrive with a sequence number ahead of the last persisted sequence on the broker, triggering `OutOfOrderSequenceException`.

### Consumer: `CoordinatorNotAvailableException`
- Consumer group state and offsets are stored in the internal `__consumer_offsets` topic.
- When the coordinator broker (`kafka1` or `kafka2`) goes down and KRaft has no quorum, the cluster cannot elect a new coordinator leader on `kafka3`, so offset commits fail with `The coordinator is not available`.

### Consumer: `UnknownHostException: kafka2: Name does not resolve`
- Docker's embedded DNS removes a container's hostname when that container stops.
- While the client retries connections to the stopped broker (`kafka2:9092`), DNS resolution fails until the container is started again.

## Fault Tolerance Summary

| Cluster Size | Quorum Required | Max Simultaneous Failures | Outcome When Exceeded |
|---|---|---|---|
| 3 nodes (current) | 2 | 1 | Halts writes and metadata/coordinator operations to prevent split-brain |
| 5 nodes | 3 | 2 | Halts writes and metadata/coordinator operations to prevent split-brain |

## Testing & Recovery

- **Test normal failover (tolerated)**: stop 1 node (`docker stop kafka1`). Producing, consuming, and offset commits continue after a brief leader election because 2 of 3 nodes remain up.
- **Recover from quorum loss**: start at least one stopped broker (`docker start kafka1` or `docker start kafka2`). Restoring a 2/3 majority brings KRaft quorum and ISR back online automatically.
