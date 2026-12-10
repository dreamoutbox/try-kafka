#!/usr/bin/env bash
# producer.sh - Send messages to a Kafka topic
#
# Usage:
#   ./producer.sh [topic] [message]
#   ./producer.sh                                  # interactive mode on default topic
#   ./producer.sh my-topic "Hello Kafka"           # single message
#   ./producer.sh my-topic --interval [seconds]    # send timestamp every N seconds (default: 1)
#   printf "msg1\nmsg2\n" | ./producer.sh my-topic # pipe messages

set -euo pipefail

BOOTSTRAP_SERVERS="${KAFKA_BOOTSTRAP:-kafka1:9092,kafka2:9092,kafka3:9092}"
KAFKA_BIN="/opt/kafka/bin"
CONTAINER="kafka-client"
DEFAULT_TOPIC="test-topic"
DEFAULT_INTERVAL="1"

TOPIC=""
MESSAGE=""
INTERVAL_MODE=false
INTERVAL="$DEFAULT_INTERVAL"

# Validate that an interval value is a positive integer or decimal number.
# Params:
#   $1 - interval value in seconds
# Example:
#   validate_interval "0.5"
validate_interval() {
  local value="$1"
  if [[ ! "$value" =~ ^[0-9]+([.][0-9]+)?$ ]] || ! awk "BEGIN { exit !($value > 0) }"; then
    echo "[x] Invalid interval '$value': expected a positive number of seconds (e.g. 1 or 0.5)." >&2
    exit 1
  fi
}

# Parse CLI flags and positional arguments into TOPIC, MESSAGE, INTERVAL_MODE, and INTERVAL.
# Params:
#   $@ - raw command-line arguments passed to the script
# Example:
#   parse_args my-topic --interval 2
parse_args() {
  while [[ $# -gt 0 ]]; do
    case "$1" in
      -i|--interval)
        INTERVAL_MODE=true
        shift
        if [[ $# -gt 0 && "$1" =~ ^-?[0-9]+([.][0-9]+)?$ ]]; then
          INTERVAL="$1"
          shift
        fi
        ;;
      --interval=*)
        INTERVAL_MODE=true
        INTERVAL="${1#*=}"
        shift
        ;;
      *)
        if [[ -z "$TOPIC" ]]; then
          TOPIC="$1"
        elif [[ -z "$MESSAGE" ]]; then
          MESSAGE="$1"
        else
          echo "[x] Unexpected argument: $1" >&2
          exit 1
        fi
        shift
        ;;
    esac
  done

  TOPIC="${TOPIC:-$DEFAULT_TOPIC}"

  if [[ "$INTERVAL_MODE" == true && -n "$MESSAGE" ]]; then
    echo "[x] Cannot combine a single message with --interval mode." >&2
    exit 1
  fi

  if [[ "$INTERVAL_MODE" == true ]]; then
    validate_interval "$INTERVAL"
  fi
}

# Ensure the target Kafka topic exists before producing messages.
# Params:
#   $1 - topic name
# Example:
#   ensure_topic "demo"
ensure_topic() {
  local topic="$1"
  echo "[*] Ensuring topic '$topic' exists..."
  docker exec "$CONTAINER" "$KAFKA_BIN/kafka-topics.sh" \
    --bootstrap-server "$BOOTSTRAP_SERVERS" \
    --create \
    --topic "$topic" \
    --partitions 3 \
    --replication-factor 3 \
    --if-not-exists 2>/dev/null || true
}

# Continuously send ISO-8601 timestamps to the topic on a fixed interval
# over a single long-lived kafka-console-producer session until interrupted.
# Params:
#   $1 - topic name
#   $2 - sleep interval in seconds
# Example:
#   produce_interval "demo" "2"
produce_interval() {
  local topic="$1"
  local interval="$2"

  echo "[*] Sending timestamp messages to topic '$topic' every ${interval}s. Press Ctrl+C to stop."
  echo "---"

  # Keep one producer JVM open rather than spawning a container exec per message.
  (
    trap 'exit 0' INT TERM
    while true; do
      local timestamp
      timestamp="$(date '+%Y-%m-%dT%H:%M:%S.%3N%:z')"
      printf '[sent] %s\n' "$timestamp" >&2
      printf '%s\n' "$timestamp"
      sleep "$interval"
    done
  ) | docker exec -i "$CONTAINER" "$KAFKA_BIN/kafka-console-producer.sh" \
    --bootstrap-server "$BOOTSTRAP_SERVERS" \
    --topic "$topic" || true

  echo ""
  echo "[*] Stopped interval producer for topic '$topic'."
}

parse_args "$@"
ensure_topic "$TOPIC"

if [[ "$INTERVAL_MODE" == true ]]; then
  produce_interval "$TOPIC" "$INTERVAL"
elif [[ -n "$MESSAGE" ]]; then
  # Single message mode
  echo "[*] Sending message to topic '$TOPIC'..."
  echo "$MESSAGE" | docker exec -i "$CONTAINER" "$KAFKA_BIN/kafka-console-producer.sh" \
    --bootstrap-server "$BOOTSTRAP_SERVERS" \
    --topic "$TOPIC"
  echo "[ok] Message sent: $MESSAGE"
elif ! [ -t 0 ]; then
  # Piped input mode
  echo "[*] Sending piped messages to topic '$TOPIC'..."
  docker exec -i "$CONTAINER" "$KAFKA_BIN/kafka-console-producer.sh" \
    --bootstrap-server "$BOOTSTRAP_SERVERS" \
    --topic "$TOPIC"
  echo "[ok] Done sending messages."
else
  # Interactive mode
  echo "[*] Entering interactive producer for topic '$TOPIC'."
  echo "    Type messages and press Enter to send. Ctrl+C or Ctrl+D to exit."
  echo "---"
  docker exec -it "$CONTAINER" "$KAFKA_BIN/kafka-console-producer.sh" \
    --bootstrap-server "$BOOTSTRAP_SERVERS" \
    --topic "$TOPIC"
fi
