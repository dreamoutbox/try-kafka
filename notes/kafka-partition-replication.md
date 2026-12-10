# Kafka: partitions, replication, and leadership

## Core model

- A **topic** is split into **partitions** (`num.partitions`).
- Each partition has `replication.factor` total copies spread across brokers: **1 leader + (N-1) followers**.
- Leadership is **per-partition**, not per-topic. Different partitions of the same topic typically have different leader brokers.
- Producers write directly to the **partition leader** (discovered via the `Metadata` API, then cached).
- Consumers read from the **partition leader** by default. Followers only replicate — they don't serve read traffic unless you opt into [KIP-392 follower fetching](https://cwiki.apache.org/confluence/display/KAFKA/KIP-392%3A+Allow+consumers+to+fetch+from+closest+replica) (rack-aware reads, reduces cross-AZ cost).
- On broker crash, the controller promotes an in-sync replica (ISR) to leader **per partition it was leading** — not a single topic-wide failover.

## Example: 1 topic, 3 partitions, replication factor 3, 3 brokers

With RF=3 and only 3 brokers, every broker ends up holding a replica of **every** partition. Leadership is distributed so load spreads evenly:

```mermaid
graph TD
    subgraph B1["Broker 1"]
        B1P0["P0 — leader<br/>accepts writes"]
        B1P1["P1 — follower<br/>replicates only"]
        B1P2["P2 — follower<br/>replicates only"]
    end

    subgraph B2["Broker 2"]
        B2P0["P0 — follower<br/>replicates only"]
        B2P1["P1 — leader<br/>accepts writes"]
        B2P2["P2 — follower<br/>replicates only"]
    end

    subgraph B3["Broker 3"]
        B3P0["P0 — follower<br/>replicates only"]
        B3P1["P1 — follower<br/>replicates only"]
        B3P2["P2 — leader<br/>accepts writes"]
    end

    classDef leaderP0 fill:#378ADD,stroke:#042C53,color:#042C53
    classDef followerP0 fill:#E6F1FB,stroke:#378ADD,color:#185FA5
    classDef leaderP1 fill:#1D9E75,stroke:#04342C,color:#04342C
    classDef followerP1 fill:#E1F5EE,stroke:#1D9E75,color:#0F6E56
    classDef leaderP2 fill:#D85A30,stroke:#4A1B0C,color:#4A1B0C
    classDef followerP2 fill:#FAECE7,stroke:#D85A30,color:#993C1D

    class B1P0 leaderP0
    class B2P0,B3P0 followerP0
    class B2P1 leaderP1
    class B1P1,B3P1 followerP1
    class B3P2 leaderP2
    class B1P2,B2P2 followerP2
```

## Key corrections to a common mental model

| Wrong assumption | Correct model |
|---|---|
| "3 replication factor" = 3 *extra* copies on top of the partition | RF=3 = 3 **total** copies (1 leader + 2 followers) |
| A broker "owns" one partition | A broker holds a **replica of every partition** when brokers ≈ replication factor |
| There's a "leader of the topic" | Leadership is **per-partition**; one topic can have leaders spread across all brokers |
| Postgres-style: write to primary, read from replica | Kafka: write **and** read both go to the partition leader by default (followers are failover-only, unless KIP-392 is enabled) |

## Write-throughput implication

Partition count is the write-scaling knob — more partitions = more leaders = more brokers taking write load in parallel. Under-partitioning a high-throughput topic bottlenecks on a single leader broker.
