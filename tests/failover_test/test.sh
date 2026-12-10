#!/usr/bin/env bash
# tests/failover_test/test.sh - Verify Kafka KRaft quorum failover & recovery behavior.
#
# Scenarios verified:
#   1. Down kafka1 (2/3 up)         -> producer & consumer still work
#   2. Down kafka2 (1/3 up)         -> quorum lost; producer & consumer both fail
#   3. Up kafka2   (2/3 up)         -> quorum restored; producer & consumer work again
#   4. Up kafka1   (3/3 up)         -> full cluster; producer & consumer work
#
# Usage:
#   ./tests/failover_test/test.sh

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=../lib.sh
source "$SCRIPT_DIR/../lib.sh"

RUN_ID="$(date +%s)-$$"
TOPIC="failover-test"

# Always bring stopped brokers back up on exit.
cleanup() {
  log_step "Cleanup"
  log_info "Ensuring all brokers are running..."
  ensure_brokers_up kafka1 kafka2 kafka3
}
trap cleanup EXIT

log_step "Preflight"
require_containers_running "$KAFKA_CLIENT_CONTAINER" kafka1 kafka2 kafka3
log_info "Recreating test topic '$TOPIC' (3 partitions, RF=3)..."
recreate_topic "$TOPIC" 3 3

# 1. Down kafka1 (2/3 brokers up -> quorum + min.insync.replicas=2 intact)
log_step "Step 1: Down kafka1 (2/3 brokers up)"
stop_broker kafka1
MSG_STEP1="step1-kafka1-down-${RUN_ID}"
assert_can_produce \
  "Producer can still send message with kafka1 down" \
  "$TOPIC" "$MSG_STEP1"
assert_can_consume \
  "Consumer can still consume message with kafka1 down" \
  "$TOPIC" "${TOPIC}-${RUN_ID}-g1" "$MSG_STEP1"

# 2. Down kafka2 (1/3 brokers up -> KRaft quorum lost, min ISR violated)
log_step "Step 2: Down kafka2 (1/3 brokers up - no quorum)"
stop_broker kafka2
MSG_STEP2="step2-no-quorum-${RUN_ID}"
assert_cannot_produce \
  "Producer CANNOT send message with kafka1 and kafka2 down" \
  "$TOPIC" "$MSG_STEP2"
# Uses a fresh consumer group against a topic that already has MSG_STEP1, so a
# healthy cluster would consume immediately; failure proves consumer group cannot work.
assert_cannot_consume \
  "Consumer CANNOT consume message with kafka1 and kafka2 down" \
  "$TOPIC" "${TOPIC}-${RUN_ID}-g2"

# 3. Up kafka2 (2/3 brokers up -> quorum restored)
log_step "Step 3: Up kafka2 (2/3 brokers up - quorum restored)"
start_broker kafka2
MSG_STEP3="step3-kafka2-up-${RUN_ID}"
assert_can_produce \
  "Producer can send message again after kafka2 is up" \
  "$TOPIC" "$MSG_STEP3"
assert_can_consume \
  "Consumer can consume message again after kafka2 is up" \
  "$TOPIC" "${TOPIC}-${RUN_ID}-g3" "$MSG_STEP3"

# 4. Up kafka1 (3/3 brokers up -> full cluster healthy)
log_step "Step 4: Up kafka1 (3/3 brokers up - full cluster)"
start_broker kafka1
MSG_STEP4="step4-all-up-${RUN_ID}"
assert_can_produce \
  "Producer can send message after kafka1 is up" \
  "$TOPIC" "$MSG_STEP4"
assert_can_consume \
  "Consumer can consume message after kafka1 is up" \
  "$TOPIC" "${TOPIC}-${RUN_ID}-g4" "$MSG_STEP4"

print_summary
