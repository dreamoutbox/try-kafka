#!/usr/bin/env bash
# tests/retention_test/test.sh - Verify Kafka retention.ms prunes expired closed segments.
#
# Scenarios verified:
#   1. Copy root docker-compose.yml into tests/retention_test/ and set
#      KAFKA_LOG_RETENTION_CHECK_INTERVAL_MS=5000 on kafka1..3 via set_compose_env.
#   2. Create 1-partition topic with cleanup.policy=delete, retention.ms=20000, segment.ms=3000.
#   3. Produce old message -> readable, earliest offset is 0.
#   4. Wait past segment.ms and produce newer message -> rolls old segment into closed segment 0.
#   5. Wait past old message's retention.ms + sweeper interval -> earliest offset advances >= 1,
#      old message is pruned, and newer message (still within retention.ms) remains.
#
# Usage:
#   ./tests/retention_test/test.sh

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
ROOT_COMPOSE="$REPO_ROOT/docker-compose.yml"
TEST_COMPOSE="$SCRIPT_DIR/docker-compose.yml"

# shellcheck source=tests/lib.sh
source "$REPO_ROOT/tests/lib.sh"

RUN_ID="$(date +%s)-$$"
TOPIC="retention-test"
CHECK_INTERVAL_MS="5000"
RETENTION_MS="20000"
SEGMENT_MS="3000"
ROLL_WAIT_SEC="4"
PRUNE_WAIT_SEC="40"
LAST_EARLIEST_OFFSET=""

# Check whether partition 0 earliest offset has advanced past offset 0.
# Records the observed offset in LAST_EARLIEST_OFFSET to avoid an extra CLI call.
# Params: none (uses global TOPIC)
# Example: retry_until 40 2 earliest_offset_advanced
earliest_offset_advanced() {
  LAST_EARLIEST_OFFSET="$(get_partition_earliest_offset "$TOPIC" 0)"
  [[ -n "$LAST_EARLIEST_OFFSET" && "$LAST_EARLIEST_OFFSET" -ge 1 ]]
}

# Remove temporary compose copy and restore brokers to root docker-compose.yml.
# Params: none
# Example: trap cleanup EXIT
cleanup() {
  log_step "Cleanup"
  if [[ -f "$TEST_COMPOSE" ]]; then
    rm -f "$TEST_COMPOSE"
    log_info "Removed temporary compose file: tests/retention_test/docker-compose.yml"
  fi
  log_info "Restoring kafka1, kafka2, kafka3 to root docker-compose.yml..."
  docker compose -f "$ROOT_COMPOSE" --project-directory "$REPO_ROOT" \
    up -d --no-deps kafka1 kafka2 kafka3 || true
  log_info "Waiting for restored brokers to become ready..."
  if wait_for_brokers_ready 3 60; then
    log_info "Cleanup complete (all 3 brokers ready)."
  else
    log_info "Warning: brokers did not all report ready within 60s during cleanup."
  fi
}
trap cleanup EXIT

log_step "Preflight: Prepare test compose with short retention check interval"
cp "$ROOT_COMPOSE" "$TEST_COMPOSE"
set_compose_env "$TEST_COMPOSE" \
  KAFKA_LOG_RETENTION_CHECK_INTERVAL_MS "$CHECK_INTERVAL_MS" \
  kafka1 kafka2 kafka3

log_info "Starting kafka1, kafka2, kafka3, kafka-client from tests/retention_test/docker-compose.yml..."
docker compose -f "$TEST_COMPOSE" --project-directory "$REPO_ROOT" \
  up -d --no-deps kafka1 kafka2 kafka3 kafka-client

log_info "Waiting for all 3 brokers to become ready..."
if ! wait_for_brokers_ready 3 60; then
  fail "All 3 brokers did not become ready within 60s"
  print_summary
  exit 1
fi

effective_interval="$(get_broker_config 1 log.retention.check.interval.ms)"
if [[ "$effective_interval" == "$CHECK_INTERVAL_MS" ]]; then
  pass "Broker 1 log.retention.check.interval.ms is ${CHECK_INTERVAL_MS}ms"
else
  fail "Expected log.retention.check.interval.ms=${CHECK_INTERVAL_MS}, got '${effective_interval}'"
fi

log_info "Recreating topic '$TOPIC' (1 partition, RF=3, retention.ms=${RETENTION_MS}, segment.ms=${SEGMENT_MS})..."
recreate_topic "$TOPIC" 1 3 \
  "cleanup.policy=delete" \
  "retention.ms=${RETENTION_MS}" \
  "segment.ms=${SEGMENT_MS}" \
  "min.insync.replicas=2"

log_step "Step 1: Produce old message and verify initial retention state"
MSG_OLD="old-msg-${RUN_ID}"
assert_can_produce \
  "Producer sends old message" \
  "$TOPIC" "$MSG_OLD"

initial_offset="$(get_partition_earliest_offset "$TOPIC" 0)"
if [[ "$initial_offset" == "0" ]]; then
  pass "Partition 0 earliest offset starts at 0"
else
  fail "Expected initial earliest offset 0, got '${initial_offset}'"
fi

initial_messages="$(consume_all_messages "$TOPIC" 0)"
if printf '%s\n' "$initial_messages" | grep -Fqx "$MSG_OLD"; then
  pass "Old message is consumable before retention expires"
else
  fail "Old message '$MSG_OLD' was not found before retention expired"
fi

log_step "Step 2: Roll active segment after segment.ms (${SEGMENT_MS}ms)"
log_info "Sleeping ${ROLL_WAIT_SEC}s so segment 0 ages past segment.ms..."
sleep "$ROLL_WAIT_SEC"

MSG_NEW="new-msg-${RUN_ID}"
assert_can_produce \
  "Producer sends newer trigger message to roll segment 0" \
  "$TOPIC" "$MSG_NEW"

log_step "Step 3: Wait for retention.ms (${RETENTION_MS}ms) and verify pruning"
log_info "Polling up to ${PRUNE_WAIT_SEC}s for partition 0 earliest offset to advance..."
if retry_until "$PRUNE_WAIT_SEC" 2 earliest_offset_advanced; then
  pass "Partition 0 earliest offset advanced to ${LAST_EARLIEST_OFFSET} (segment 0 pruned)"
else
  fail "Partition 0 earliest offset stayed at '${LAST_EARLIEST_OFFSET}' after ${PRUNE_WAIT_SEC}s"
fi

retained_messages="$(consume_all_messages "$TOPIC" 0)"
if printf '%s\n' "$retained_messages" | grep -Fqx "$MSG_OLD"; then
  fail "Old message '$MSG_OLD' was still present after retention.ms"
else
  pass "Old message was pruned after retention.ms"
fi

if printf '%s\n' "$retained_messages" | grep -Fqx "$MSG_NEW"; then
  pass "Newer message still within retention.ms is retained"
else
  fail "Newer message '$MSG_NEW' was unexpectedly missing"
fi

print_summary
