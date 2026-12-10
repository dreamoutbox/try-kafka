# Kafka Log Retention Mechanics (`retention.ms`)

Notes on how Apache Kafka deletes expired messages under `cleanup.policy=delete`, and what is required to test `retention.ms` reliably.

## Core Rules

1. **Deletion happens per log segment, never per individual message**
   - Each partition log on disk is split into numbered segment files (`.log`, `.index`, `.timeindex`).
   - Kafka never truncates individual records out of the middle of a file; it deletes entire closed segments once every message in the segment has expired.

2. **Active segment behavior**
   - The newest segment currently accepting appends is the **active segment**.
   - While new messages keep arriving in the active segment, its **largest timestamp** keeps advancing, so **earlier messages in that same active segment cannot be deleted** until a segment roll closes it.
   - If the active segment goes completely idle (no newer writes) and its own largest timestamp ages past `retention.ms`, Kafka rolls a fresh empty active segment and deletes the expired segment on the next retention sweep.

3. **How a segment rolls (closes)**
   - A segment rolls when either condition is met:
     - **Size-based**: segment reaches `segment.bytes` (default `1 GiB`).
     - **Time-based**: `segment.ms` (default `7 days`) has elapsed since the segment's first record timestamp **and a new message arrives on that partition**.
   - An idle partition with no new writes will not roll by `segment.ms` alone, so its last active segment remains intact indefinitely.

4. **Expiration uses the largest timestamp in the closed segment**
   - A closed segment is eligible for deletion only when:
     `now - max_message_timestamp_in_segment > retention.ms`
   - Under the default `message.timestamp.type=CreateTime`, timestamps come from the producer. One newer message inside a segment keeps the entire segment alive until that newest timestamp also ages past `retention.ms`.

5. **Deletion runs on a broker-level background sweeper**
   - The cleaner thread wakes up every `log.retention.check.interval.ms` (default `300000` ms / 5 minutes; configured via `KAFKA_LOG_RETENTION_CHECK_INTERVAL_MS` in Docker).
   - This is a **broker-level, read-only** config: it cannot be overridden per topic and requires a broker restart to change.
   - Worst-case deletion delay after a segment expires is approximately `log.retention.check.interval.ms`.

6. **Logical deletion vs. physical file unlink (`file.delete.delay.ms`)**
   - When the retention sweeper marks a closed segment for deletion:
     - Kafka **immediately** advances the partition's log start offset (`earliest` offset) and stops serving those messages to consumers.
     - The files are renamed with a `.deleted` suffix and physically unlinked from disk after `file.delete.delay.ms` (default `60000` ms / 1 minute).
   - Tests and consumers observe pruning immediately after the sweeper ticks — they do not need to wait for `file.delete.delay.ms`.

## Key Config Reference

| Config | Scope | Default | Role |
|---|---|---|---|
| `cleanup.policy` | Topic / Broker | `delete` | Must include `delete` for time/size retention to prune segments |
| `retention.ms` | Topic / Broker | `604800000` (7d) | Max age of a closed segment's largest timestamp before deletion (`-1` = unlimited) |
| `retention.bytes` | Topic / Broker | `-1` (unlimited) | Max total size per partition before oldest closed segments are deleted |
| `segment.ms` | Topic / Broker | `604800000` (7d) | Max age before the next write rolls the active segment |
| `segment.bytes` | Topic / Broker | `1073741824` (1 GiB) | Max segment file size before rolling a new segment |
| `log.retention.check.interval.ms` | Broker (read-only) | `300000` (5m) | How often the broker scans closed segments for expiration |
| `file.delete.delay.ms` | Topic / Broker | `60000` (1m) | Delay before `.deleted` segment files are unlinked from disk |

## How to Test `retention.ms` Reliably

A naive test ("set `retention.ms=5000`, produce one message, sleep 6s, assert it is gone") fails for two reasons: the message stays in the active segment (never deleted), and the default broker sweeper only checks every 5 minutes.

Working test recipe (implemented in `tests/retention_test/test.sh`):

1. Run brokers with a short `KAFKA_LOG_RETENTION_CHECK_INTERVAL_MS` (e.g. `5000` ms) using a temporary copy of `docker-compose.yml`.
2. Create a **1-partition** test topic (so all messages land on partition `0`) with:
   - `cleanup.policy=delete`
   - `retention.ms=20000` (long enough that the newer message stays valid while assertions run)
   - `segment.ms=3000` (short enough that the newer message rolls the old segment)
3. Produce `old-msg` and verify partition `0` earliest offset is `0` and `old-msg` is readable.
4. Wait past `segment.ms` (about half of `retention.ms`), then produce `new-msg` to seal `old-msg` in closed segment `0` while `new-msg` starts segment `1`.
5. Poll until partition `0` earliest offset advances from `0` to `>= 1` (after `old-msg` ages past `retention.ms` and the sweeper ticks).
6. Consume `--from-beginning` before `new-msg` ages past `retention.ms` and verify:
   - `old-msg` is gone (pruned).
   - `new-msg` is still present (still within `retention.ms`).
