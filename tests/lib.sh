#!/usr/bin/env bash
# tests/lib.sh - Shared helpers for Kafka cluster integration tests.
#
# Source this file from test scripts in tests/:
#   source "$(dirname "$0")/lib.sh"

KAFKA_BOOTSTRAP="${KAFKA_BOOTSTRAP:-kafka1:9092,kafka2:9092,kafka3:9092}"
KAFKA_CLIENT_CONTAINER="${KAFKA_CLIENT_CONTAINER:-kafka-client}"
KAFKA_BIN="/opt/kafka/bin"

# Timeouts for individual produce/consume probes and recovery retries.
PROBE_TIMEOUT_SEC="${PROBE_TIMEOUT_SEC:-15}"
CONSUME_TIMEOUT_MS="${CONSUME_TIMEOUT_MS:-5000}"
RECOVERY_WAIT_SEC="${RECOVERY_WAIT_SEC:-45}"
RETRY_SLEEP_SEC="${RETRY_SLEEP_SEC:-2}"

PASS_COUNT=0
FAIL_COUNT=0

# Print a visual section header for a test phase.
# Params:
#   $1 - step title
# Example:
#   log_step "Phase 1: Stop kafka1"
log_step() {
  echo ""
  echo "=== $1 ==="
}

# Print an informational message.
# Params:
#   $1 - message text
# Example:
#   log_info "Creating test topic demo"
log_info() {
  echo "[*] $1"
}

# Record a passing assertion.
# Params:
#   $1 - assertion description
# Example:
#   pass "Producer sent message"
pass() {
  PASS_COUNT=$((PASS_COUNT + 1))
  echo "[PASS] $1"
}

# Record a failing assertion.
# Params:
#   $1 - assertion description
# Example:
#   fail "Producer failed to send message"
fail() {
  FAIL_COUNT=$((FAIL_COUNT + 1))
  echo "[FAIL] $1" >&2
}

# Print the final pass/fail summary and return non-zero if any assertion failed.
# Example:
#   print_summary
print_summary() {
  echo ""
  echo "=== Summary ==="
  echo "Passed: $PASS_COUNT"
  echo "Failed: $FAIL_COUNT"
  [[ "$FAIL_COUNT" -eq 0 ]]
}

# Check whether a Docker container is currently in the running state.
# Params:
#   $1 - container name
# Example:
#   is_container_running "kafka1"
is_container_running() {
  local container="$1"
  local state
  state="$(docker inspect -f '{{.State.Running}}' "$container" 2>/dev/null || echo "false")"
  [[ "$state" == "true" ]]
}

# Abort the test if any required container is not running.
# Params:
#   $@ - list of container names
# Example:
#   require_containers_running kafka-client kafka1 kafka2 kafka3
require_containers_running() {
  local container
  for container in "$@"; do
    if ! is_container_running "$container"; then
      echo "[x] Required container '$container' is not running. Start the cluster with ./up.sh first." >&2
      exit 1
    fi
  done
}

# Stop a Kafka broker container.
# Params:
#   $1 - broker container name
# Example:
#   stop_broker "kafka1"
stop_broker() {
  local container="$1"
  log_info "Stopping broker '$container'..."
  docker stop "$container" >/dev/null
}

# Start a Kafka broker container.
# Params:
#   $1 - broker container name
# Example:
#   start_broker "kafka1"
start_broker() {
  local container="$1"
  log_info "Starting broker '$container'..."
  docker start "$container" >/dev/null
}

# Ensure all listed broker containers are running (used in EXIT cleanup traps).
# Params:
#   $@ - list of broker container names
# Example:
#   ensure_brokers_up kafka1 kafka2 kafka3
ensure_brokers_up() {
  local container
  for container in "$@"; do
    if ! is_container_running "$container"; then
      docker start "$container" >/dev/null 2>&1 || true
    fi
  done
}

# Retry a command until it succeeds or max_wait_sec elapses.
# Params:
#   $1 - maximum wait time in seconds
#   $2 - sleep interval between attempts in seconds
#   $3... - command and arguments to run
# Example:
#   retry_until 45 2 produce_message my-topic "hello"
retry_until() {
  local max_wait="$1"
  local sleep_sec="$2"
  shift 2

  local deadline=$((SECONDS + max_wait))
  while true; do
    if "$@"; then
      return 0
    fi
    if (( SECONDS >= deadline )); then
      return 1
    fi
    sleep "$sleep_sec"
  done
}

# Create a Kafka topic via kafka-client.
# Params:
#   $1 - topic name
#   $2 - number of partitions (default: 3)
#   $3 - replication factor (default: 3)
#   $4... - optional topic configs as key=value pairs (e.g. retention.ms=5000)
# Example:
#   create_topic "retention-test" 1 3 "retention.ms=5000" "segment.ms=2000"
create_topic() {
  local topic="$1"
  local partitions="${2:-3}"
  local replication_factor="${3:-3}"
  shift $(( $# >= 3 ? 3 : $# ))

  local config_args=()
  local cfg
  for cfg in "$@"; do
    config_args+=(--config "$cfg")
  done

  docker exec "$KAFKA_CLIENT_CONTAINER" "$KAFKA_BIN/kafka-topics.sh" \
    --bootstrap-server "$KAFKA_BOOTSTRAP" \
    --create \
    --topic "$topic" \
    --partitions "$partitions" \
    --replication-factor "$replication_factor" \
    "${config_args[@]}" \
    --if-not-exists >/dev/null 2>&1
}

# Check whether a Kafka topic currently exists.
# Params:
#   $1 - topic name
# Example:
#   topic_exists "failover-test"
topic_exists() {
  local topic="$1"
  docker exec "$KAFKA_CLIENT_CONTAINER" "$KAFKA_BIN/kafka-topics.sh" \
    --bootstrap-server "$KAFKA_BOOTSTRAP" \
    --list 2>/dev/null | grep -Fx "$topic" >/dev/null
}

# Check that a Kafka topic does not exist (helper for retry_until after delete).
# Params:
#   $1 - topic name
# Example:
#   retry_until 30 1 topic_absent "failover-test"
topic_absent() {
  ! topic_exists "$1"
}

# Delete a Kafka topic via kafka-client (best-effort cleanup).
# Params:
#   $1 - topic name
# Example:
#   delete_topic "failover-test"
delete_topic() {
  local topic="$1"
  docker exec "$KAFKA_CLIENT_CONTAINER" "$KAFKA_BIN/kafka-topics.sh" \
    --bootstrap-server "$KAFKA_BOOTSTRAP" \
    --delete \
    --topic "$topic" >/dev/null 2>&1 || true
}

# Delete a topic if it exists, wait for deletion to finish, then create it fresh.
# Params:
#   $1 - topic name
#   $2 - number of partitions (default: 3)
#   $3 - replication factor (default: 3)
#   $4... - optional topic configs as key=value pairs (e.g. retention.ms=5000)
# Example:
#   recreate_topic "retention-test" 1 3 "retention.ms=5000" "segment.ms=2000"
recreate_topic() {
  local topic="$1"
  local partitions="${2:-3}"
  local replication_factor="${3:-3}"
  shift $(( $# >= 3 ? 3 : $# ))

  if topic_exists "$topic"; then
    delete_topic "$topic"
    retry_until "$RECOVERY_WAIT_SEC" 1 topic_absent "$topic"
  fi
  retry_until "$RECOVERY_WAIT_SEC" "$RETRY_SLEEP_SEC" \
    create_topic "$topic" "$partitions" "$replication_factor" "$@"
}

# Send a single message synchronously with acks=all and bounded timeouts.
# Returns 0 only if the broker acknowledges the write without error.
# Params:
#   $1 - topic name
#   $2 - message payload
# Example:
#   produce_message "failover-test" "msg-1"
produce_message() {
  local topic="$1"
  local message="$2"

  # Use --sync so broker/quorum errors surface as a non-zero exit code.
  printf '%s\n' "$message" \
    | timeout "$PROBE_TIMEOUT_SEC" \
      docker exec -i "$KAFKA_CLIENT_CONTAINER" "$KAFKA_BIN/kafka-console-producer.sh" \
        --bootstrap-server "$KAFKA_BOOTSTRAP" \
        --topic "$topic" \
        --sync \
        --request-required-acks all \
        --request-timeout-ms 3000 \
        --message-send-max-retries 1 \
        --command-property max.block.ms=5000 \
        --command-property delivery.timeout.ms=6000 \
        --command-property linger.ms=0 >/dev/null 2>&1
}

# Consume messages from a topic using a consumer group and check for an exact message.
# Returns 0 if expected_message is received; returns non-zero otherwise.
# Params:
#   $1 - topic name
#   $2 - consumer group id
#   $3 - exact message string to look for (empty string matches any non-empty message)
# Example:
#   consume_expect_message "failover-test" "test-group-1" "msg-1"
consume_expect_message() {
  local topic="$1"
  local group="$2"
  local expected="${3:-}"
  local output

  # Bound both Kafka API timeout and outer process timeout so a missing coordinator
  # cannot hang the test indefinitely.
  output="$(timeout "$PROBE_TIMEOUT_SEC" \
    docker exec "$KAFKA_CLIENT_CONTAINER" "$KAFKA_BIN/kafka-console-consumer.sh" \
      --bootstrap-server "$KAFKA_BOOTSTRAP" \
      --topic "$topic" \
      --group "$group" \
      --from-beginning \
      --timeout-ms "$CONSUME_TIMEOUT_MS" \
      --command-property group.protocol=consumer \
      --command-property default.api.timeout.ms=5000 2>/dev/null || true)"

  if [[ -n "$expected" ]]; then
    printf '%s\n' "$output" | grep -Fqx "$expected"
    return $?
  fi

  [[ -n "$output" ]]
}

# Assert that the producer can send a message (retrying up to wait_sec for failover/recovery).
# Params:
#   $1 - assertion description
#   $2 - topic name
#   $3 - message payload
#   $4 - max wait seconds (default: RECOVERY_WAIT_SEC)
# Example:
#   assert_can_produce "Producer sends with kafka1 down" "$TOPIC" "msg-1"
assert_can_produce() {
  local desc="$1"
  local topic="$2"
  local message="$3"
  local max_wait="${4:-$RECOVERY_WAIT_SEC}"

  if retry_until "$max_wait" "$RETRY_SLEEP_SEC" produce_message "$topic" "$message"; then
    pass "$desc"
  else
    fail "$desc (could not produce '$message' within ${max_wait}s)"
  fi
}

# Assert that the producer CANNOT send a message.
# Params:
#   $1 - assertion description
#   $2 - topic name
#   $3 - message payload
# Example:
#   assert_cannot_produce "Producer blocked without quorum" "$TOPIC" "msg-blocked"
assert_cannot_produce() {
  local desc="$1"
  local topic="$2"
  local message="$3"

  if produce_message "$topic" "$message"; then
    fail "$desc (produce unexpectedly succeeded)"
  else
    pass "$desc"
  fi
}

# Assert that a consumer group can consume the expected message (retrying for failover/recovery).
# Params:
#   $1 - assertion description
#   $2 - topic name
#   $3 - consumer group id
#   $4 - expected message payload
#   $5 - max wait seconds (default: RECOVERY_WAIT_SEC)
# Example:
#   assert_can_consume "Consumer reads msg-1" "$TOPIC" "group-1" "msg-1"
assert_can_consume() {
  local desc="$1"
  local topic="$2"
  local group="$3"
  local expected="$4"
  local max_wait="${5:-$RECOVERY_WAIT_SEC}"

  if retry_until "$max_wait" "$RETRY_SLEEP_SEC" consume_expect_message "$topic" "$group" "$expected"; then
    pass "$desc"
  else
    fail "$desc (did not consume '$expected' within ${max_wait}s)"
  fi
}

# Assert that a consumer group CANNOT consume messages from the topic.
# Params:
#   $1 - assertion description
#   $2 - topic name
#   $3 - consumer group id
# Example:
#   assert_cannot_consume "Consumer blocked without quorum" "$TOPIC" "group-blocked"
assert_cannot_consume() {
  local desc="$1"
  local topic="$2"
  local group="$3"

  if consume_expect_message "$topic" "$group" ""; then
    fail "$desc (consumer unexpectedly received messages)"
  else
    pass "$desc"
  fi
}

# Set or insert an environment variable in specific services of a Docker Compose file.
# Matches strictly by env key (ignoring the existing value) so future default value
# changes in docker-compose.yml do not break tests. Inserts the key if missing.
# Params:
#   $1 - path to docker-compose.yml copy to modify in place
#   $2 - environment variable key (e.g. KAFKA_LOG_RETENTION_CHECK_INTERVAL_MS)
#   $3 - new environment variable value (e.g. 5000)
#   $4... - one or more target service names (e.g. kafka1 kafka2 kafka3)
# Example:
#   set_compose_env "./docker-compose.yml" KAFKA_LOG_RETENTION_CHECK_INTERVAL_MS 5000 kafka1 kafka2 kafka3
set_compose_env() {
  local compose_file="$1"
  local env_key="$2"
  local env_val="$3"
  shift 3

  if [[ ! -f "$compose_file" ]]; then
    echo "[x] Compose file not found: $compose_file" >&2
    return 1
  fi
  if [[ ! "$env_key" =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]]; then
    echo "[x] Invalid environment variable key: $env_key" >&2
    return 1
  fi
  if [[ $# -eq 0 ]]; then
    echo "[x] set_compose_env requires at least one target service name." >&2
    return 1
  fi

  local services_csv
  services_csv="$(IFS=','; echo "$*")"

  local tmp_file
  tmp_file="$(mktemp "${compose_file}.tmp.XXXXXX")"

  awk -v key="$env_key" -v val="$env_val" -v svc_list="$services_csv" '
    function indent_len(line,    m) {
      match(line, /^[ ]*/)
      return RLENGTH
    }
    BEGIN {
      n = split(svc_list, arr, ",")
      for (i = 1; i <= n; i++) targets[arr[i]] = 1
      in_services = 0
      current_service = ""
      in_env = 0
      env_block_indent = 0
      env_indent = "      "
      replaced = 0
    }
    {
      # Leave environment block when indentation drops back to or below "environment:"
      if (in_env && $0 !~ /^[[:space:]]*$/ && $0 !~ /^[[:space:]]*#/) {
        cur_indent = indent_len($0)
        if (cur_indent <= env_block_indent) {
          if (!replaced) {
            print env_indent key ": " val
          }
          in_env = 0
          replaced = 0
        }
      }

      # Track top-level sections
      if ($0 ~ /^services:[[:space:]]*$/) {
        in_services = 1
        current_service = ""
        print
        next
      }
      if ($0 ~ /^[^[:space:]#]/) {
        in_services = 0
        current_service = ""
        print
        next
      }

      # Track service names inside services: (2-space indent)
      if (in_services && $0 ~ /^  [A-Za-z0-9._-]+:[[:space:]]*$/) {
        svc = $0
        sub(/^  /, "", svc)
        sub(/:[[:space:]]*$/, "", svc)
        current_service = svc
        print
        next
      }

      # Enter target service environment: block
      if (in_services && (current_service in targets) && $0 ~ /^[[:space:]]+environment:[[:space:]]*$/) {
        in_env = 1
        env_block_indent = indent_len($0)
        env_indent = substr($0, 1, env_block_indent) "  "
        replaced = 0
        print
        next
      }

      # Inside target service environment: block
      if (in_env && $0 !~ /^[[:space:]]*$/ && $0 !~ /^[[:space:]]*#/) {
        cur_indent = indent_len($0)
        env_indent = substr($0, 1, cur_indent)
        if ($0 ~ ("^[ ]+" key "[ ]*:")) {
          print env_indent key ": " val
          replaced = 1
          next
        }
        if ($0 ~ ("^[ ]+-[ ]+" key "=")) {
          print env_indent "- " key "=" val
          replaced = 1
          next
        }
      }

      print
    }
    END {
      if (in_env && !replaced) {
        print env_indent key ": " val
      }
    }
  ' "$compose_file" > "$tmp_file"

  mv "$tmp_file" "$compose_file"
}

# Check whether at least expected_count brokers are reachable via kafka-client.
# Params:
#   $1 - minimum expected broker count
# Example:
#   brokers_ready 3
brokers_ready() {
  local expected="$1"
  local count
  # Bound each probe with timeout so early-boot broker restarts cannot stall 30-60s.
  count="$(timeout 10 docker exec -e KAFKA_HEAP_OPTS="-Xms64M -Xmx128M" \
    "$KAFKA_CLIENT_CONTAINER" "$KAFKA_BIN/kafka-broker-api-versions.sh" \
    --bootstrap-server "$KAFKA_BOOTSTRAP" 2>/dev/null \
    | grep -c '(id:' || true)"
  [[ "$count" -ge "$expected" ]]
}

# Wait until expected_count brokers respond to metadata/API-version queries.
# Params:
#   $1 - minimum expected broker count (default: 3)
#   $2 - max wait seconds (default: RECOVERY_WAIT_SEC)
# Example:
#   wait_for_brokers_ready 3 60
wait_for_brokers_ready() {
  local expected="${1:-3}"
  local max_wait="${2:-$RECOVERY_WAIT_SEC}"
  retry_until "$max_wait" "$RETRY_SLEEP_SEC" brokers_ready "$expected"
}

# Read a single effective broker configuration value via kafka-configs.sh.
# Params:
#   $1 - broker ID (e.g. 1)
#   $2 - config key (e.g. log.retention.check.interval.ms)
# Example:
#   get_broker_config 1 log.retention.check.interval.ms
get_broker_config() {
  local broker_id="$1"
  local config_key="$2"

  # Drain full input (no early awk exit) to avoid SIGPIPE under pipefail.
  docker exec "$KAFKA_CLIENT_CONTAINER" "$KAFKA_BIN/kafka-configs.sh" \
    --bootstrap-server "$KAFKA_BOOTSTRAP" \
    --entity-type brokers \
    --entity-name "$broker_id" \
    --describe --all 2>/dev/null \
    | tr -d '\r' \
    | awk -v key="$config_key" '
      !found && $1 ~ ("^" key "=") {
        print substr($1, length(key) + 2)
        found = 1
      }
    '
}

# Fetch the earliest (log start) offset for a single topic partition.
# Params:
#   $1 - topic name
#   $2 - partition number (default: 0)
# Example:
#   get_partition_earliest_offset "retention-test" 0
get_partition_earliest_offset() {
  local topic="$1"
  local partition="${2:-0}"

  docker exec "$KAFKA_CLIENT_CONTAINER" "$KAFKA_BIN/kafka-get-offsets.sh" \
    --bootstrap-server "$KAFKA_BOOTSTRAP" \
    --topic "$topic" \
    --time -2 2>/dev/null \
    | tr -d '\r' \
    | awk -F':' -v t="$topic" -v p="$partition" '
      !found && $1 == t && $2 == p {
        print $3
        found = 1
      }
    '
}

# Read all currently retained messages in a topic from the beginning without a group.
# When a partition number is given, uses direct partition assignment (--partition / --offset earliest)
# to avoid consumer group rebalance latency.
# Params:
#   $1 - topic name
#   $2 - optional partition number (e.g. 0)
# Example:
#   messages="$(consume_all_messages "retention-test" 0)"
consume_all_messages() {
  local topic="$1"
  local partition="${2:-}"

  if [[ -n "$partition" ]]; then
    timeout "$PROBE_TIMEOUT_SEC" \
      docker exec -e KAFKA_HEAP_OPTS="-Xms64M -Xmx128M" "$KAFKA_CLIENT_CONTAINER" \
        "$KAFKA_BIN/kafka-console-consumer.sh" \
        --bootstrap-server "$KAFKA_BOOTSTRAP" \
        --topic "$topic" \
        --partition "$partition" \
        --offset earliest \
        --timeout-ms 3000 2>/dev/null \
      | tr -d '\r' || true
    return
  fi

  timeout "$PROBE_TIMEOUT_SEC" \
    docker exec -e KAFKA_HEAP_OPTS="-Xms64M -Xmx128M" "$KAFKA_CLIENT_CONTAINER" \
      "$KAFKA_BIN/kafka-console-consumer.sh" \
      --bootstrap-server "$KAFKA_BOOTSTRAP" \
      --topic "$topic" \
      --from-beginning \
      --command-property group.protocol=consumer \
      --timeout-ms "$CONSUME_TIMEOUT_MS" 2>/dev/null \
    | tr -d '\r' || true
}
