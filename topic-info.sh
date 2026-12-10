#!/usr/bin/env bash
# topic-info.sh - Inspect a Kafka topic's metadata, partitions, offsets,
#                 disk size, effective configs, and consumer group lag.
#
# Usage:
#   ./topic-info.sh <topic>
# Example:
#   ./topic-info.sh my-topic

set -euo pipefail

BOOTSTRAP_SERVERS="${KAFKA_BOOTSTRAP:-kafka1:9092,kafka2:9092,kafka3:9092}"
KAFKA_BIN="/opt/kafka/bin"
CONTAINER="kafka-client"
CLI_HEAP_OPTS="-Xms64M -Xmx128M"

# Populated during inspection
TOPIC=""
TOPIC_ID=""
PARTITION_COUNT="0"
REPLICATION_FACTOR="0"
CONFIG_OVERRIDES=""
TOTAL_REPLICA_BYTES=""

declare -a PARTITIONS=()
declare -A BROKER_HOST=()
declare -A PART_LEADER=()
declare -A PART_REPLICAS=()
declare -A PART_ISR=()
declare -A EARLIEST_OFFSET=()
declare -A LATEST_OFFSET=()
declare -A REPLICA_BYTES=()
declare -A TOPIC_CONFIG=()

# Print script usage instructions.
# Params: none
# Example: usage
usage() {
  cat <<EOF
Usage: $0 <topic>

Inspect a Kafka topic (partitions, leaders, replicas, ISR, offsets, size,
key configs, and consumer group lag).

Example:
  $0 my-topic
EOF
}

# Run a Kafka CLI binary inside the kafka-client container.
# Params:
#   $1 - CLI script name under /opt/kafka/bin (e.g. kafka-topics.sh)
#   $@ - Additional arguments passed to the CLI script
# Example: run_kafka_tool kafka-topics.sh --list
run_kafka_tool() {
  local tool="$1"
  shift
  docker exec -e "KAFKA_HEAP_OPTS=$CLI_HEAP_OPTS" "$CONTAINER" \
    "$KAFKA_BIN/$tool" --bootstrap-server "$BOOTSTRAP_SERVERS" "$@"
}

# Format a byte count into a human-readable unit string.
# Params:
#   $1 - Non-negative integer byte count (or "-" if unknown)
# Example: format_bytes 2048  # -> 2.00 KiB
format_bytes() {
  local bytes="${1:-}"
  if [[ -z "$bytes" || "$bytes" == "-" ]]; then
    echo "-"
    return
  fi

  awk -v b="$bytes" 'BEGIN {
    if (b < 1024) { printf "%d B", b; exit }
    if (b < 1048576) { printf "%.2f KiB", b / 1024; exit }
    if (b < 1073741824) { printf "%.2f MiB", b / 1048576; exit }
    printf "%.2f GiB", b / 1073741824
  }'
}

# Format a duration in milliseconds into a human-readable hint.
# Params:
#   $1 - Duration in ms (or "-1" for unlimited)
# Example: format_duration_ms 604800000  # -> 7d
format_duration_ms() {
  local ms="${1:-}"
  if [[ -z "$ms" ]]; then
    echo "-"
    return
  fi
  if [[ "$ms" == "-1" ]]; then
    echo "unlimited"
    return
  fi

  awk -v ms="$ms" 'BEGIN {
    if (ms % 86400000 == 0 && ms >= 86400000) { printf "%dd", ms / 86400000; exit }
    if (ms % 3600000 == 0 && ms >= 3600000) { printf "%dh", ms / 3600000; exit }
    if (ms % 60000 == 0 && ms >= 60000) { printf "%dm", ms / 60000; exit }
    if (ms % 1000 == 0 && ms >= 1000) { printf "%ds", ms / 1000; exit }
    if (ms >= 86400000) { printf "%.1fd", ms / 86400000; exit }
    if (ms >= 3600000) { printf "%.1fh", ms / 3600000; exit }
    printf "%dms", ms
  }'
}

# Count comma-separated items in a string (0 if empty or "none").
# Params:
#   $1 - Comma-separated list (e.g. "1,2,3")
# Example: count_csv_items "1,2,3"  # -> 3
count_csv_items() {
  local csv="${1:-}"
  if [[ -z "$csv" || "$csv" == "none" ]]; then
    echo 0
    return
  fi

  local stripped="${csv//[^,]/}"
  echo $(( ${#stripped} + 1 ))
}

# Determine health status for a single partition.
# Params:
#   $1 - Leader broker ID (or "none" / "-1")
#   $2 - Replica count
#   $3 - ISR count
#   $4 - Configured min.insync.replicas (may be empty)
# Example: partition_status 3 3 2 2  # -> UNDER-REPLICATED
partition_status() {
  local leader="$1"
  local replica_count="$2"
  local isr_count="$3"
  local min_isr="${4:-}"

  if [[ -z "$leader" || "$leader" == "none" || "$leader" == "-1" ]]; then
    echo "OFFLINE"
    return
  fi
  if [[ -n "$min_isr" && "$isr_count" -lt "$min_isr" ]]; then
    echo "BELOW-MIN-ISR"
    return
  fi
  if [[ "$isr_count" -lt "$replica_count" ]]; then
    echo "UNDER-REPLICATED"
    return
  fi
  echo "OK"
}

# Query and parse kafka-topics.sh --describe for the target topic.
# Exits with status 1 if the topic does not exist or cannot be described.
# Params:
#   $1 - Topic name
# Example: load_topic_describe my-topic
load_topic_describe() {
  local topic="$1"
  local raw
  if ! raw="$(run_kafka_tool kafka-topics.sh --describe --topic "$topic" 2>&1)"; then
    if [[ "$raw" == *"does not exist"* ]]; then
      echo "[!] Topic '$topic' does not exist." >&2
    else
      echo "[!] Failed to describe topic '$topic':" >&2
      echo "$raw" >&2
    fi
    exit 1
  fi

  local parsed
  parsed="$(printf '%s\n' "$raw" | tr -d '\r' | awk -F'\t' '
    NR == 1 {
      id = ""; pc = "0"; rf = "0"; cfg = ""
      for (i = 1; i <= NF; i++) {
        if ($i ~ /^TopicId: /) id = substr($i, 10)
        else if ($i ~ /^PartitionCount: /) pc = substr($i, 17)
        else if ($i ~ /^ReplicationFactor: /) rf = substr($i, 20)
        else if ($i ~ /^Configs: /) cfg = substr($i, 10)
      }
      printf "META|%s|%s|%s|%s\n", id, pc, rf, cfg
      next
    }
    /Partition:/ {
      p = ""; l = "none"; r = ""; isr = ""
      for (i = 1; i <= NF; i++) {
        if ($i ~ /^Partition: /) p = substr($i, 12)
        else if ($i ~ /^Leader: /) l = substr($i, 9)
        else if ($i ~ /^Replicas: /) r = substr($i, 11)
        else if ($i ~ /^Isr: /) isr = substr($i, 6)
      }
      if (p != "") printf "PART|%s|%s|%s|%s\n", p, l, r, isr
    }
  ')"

  local kind f1 f2 f3 f4
  while IFS='|' read -r kind f1 f2 f3 f4; do
    if [[ "$kind" == "META" ]]; then
      TOPIC_ID="$f1"
      PARTITION_COUNT="$f2"
      REPLICATION_FACTOR="$f3"
      CONFIG_OVERRIDES="$f4"
      continue
    fi
    if [[ "$kind" == "PART" ]]; then
      PARTITIONS+=("$f1")
      PART_LEADER["$f1"]="$f2"
      PART_REPLICAS["$f1"]="$f3"
      PART_ISR["$f1"]="$f4"
    fi
  done <<< "$parsed"

  if [[ "${#PARTITIONS[@]}" -gt 0 ]]; then
    mapfile -t PARTITIONS < <(printf '%s\n' "${PARTITIONS[@]}" | sort -n)
  fi
}

# Populate BROKER_HOST map (broker_id -> host:port) from live cluster metadata.
# Params: none
# Example: load_broker_map
load_broker_map() {
  local raw
  raw="$(run_kafka_tool kafka-broker-api-versions.sh 2>/dev/null | tr -d '\r' || true)"

  local id host
  while read -r id host; do
    [[ -n "$id" && -n "$host" ]] && BROKER_HOST["$id"]="$host"
  done < <(printf '%s\n' "$raw" | awk '
    /\(id: [0-9]+/ {
      host = $1
      for (i = 2; i <= NF; i++) {
        if ($i == "(id:" && (i + 1) <= NF) {
          print $(i + 1), host
          break
        }
      }
    }
  ')
}

# Populate earliest or latest per-partition offsets via kafka-get-offsets.sh.
# Params:
#   $1 - Topic name
#   $2 - Offset timestamp selector (-2 for earliest, -1 for latest)
#   $3 - Target associative array name (EARLIEST_OFFSET or LATEST_OFFSET)
# Example: load_offsets my-topic -1 LATEST_OFFSET
load_offsets() {
  local topic="$1"
  local time_spec="$2"
  local -n target_map="$3"

  local raw
  raw="$(run_kafka_tool kafka-get-offsets.sh --topic "$topic" --time "$time_spec" 2>/dev/null | tr -d '\r' || true)"

  local t part offset
  while IFS=':' read -r t part offset; do
    if [[ "$t" == "$topic" && -n "$part" && -n "$offset" ]]; then
      target_map["$part"]="$offset"
    fi
  done <<< "$raw"
}

# Populate per-broker, per-partition disk size via kafka-log-dirs.sh.
# Requires jq on the host; skips gracefully if jq is unavailable.
# Params:
#   $1 - Topic name
# Example: load_log_sizes my-topic
load_log_sizes() {
  local topic="$1"
  if ! command -v jq >/dev/null 2>&1; then
    return
  fi

  local raw json_line
  raw="$(run_kafka_tool kafka-log-dirs.sh --describe --topic-list "$topic" 2>/dev/null | tr -d '\r' || true)"
  json_line="$(printf '%s\n' "$raw" | grep -m1 '^{' || true)"
  if [[ -z "$json_line" ]]; then
    return
  fi

  local total=0
  local broker part size
  while read -r broker part size; do
    [[ -z "$broker" || -z "$part" || -z "$size" ]] && continue
    REPLICA_BYTES["${broker}:${part}"]="$size"
    total=$(( total + size ))
  done < <(printf '%s\n' "$json_line" | jq -r --arg prefix "${topic}-" '
    (.brokers // [])[]
    | .broker as $b
    | (.logDirs // [])[]
    | (.partitions // [])[]
    | select(.partition | startswith($prefix))
    | "\($b) \(.partition | ltrimstr($prefix)) \(.size)"
  ' 2>/dev/null || true)

  TOTAL_REPLICA_BYTES="$total"
}

# Load effective topic configurations via kafka-configs.sh.
# Params:
#   $1 - Topic name
# Example: load_topic_configs my-topic
load_topic_configs() {
  local topic="$1"
  local raw
  raw="$(run_kafka_tool kafka-configs.sh --entity-type topics --entity-name "$topic" --describe --all 2>/dev/null | tr -d '\r' || true)"

  local key val
  while IFS=$'\t' read -r key val; do
    [[ -n "$key" ]] && TOPIC_CONFIG["$key"]="$val"
  done < <(printf '%s\n' "$raw" | awk '
    /^[[:space:]]+[a-z0-9._-]+=/ {
      kv = $1
      eq = index(kv, "=")
      if (eq > 1) {
        printf "%s\t%s\n", substr(kv, 1, eq - 1), substr(kv, eq + 1)
      }
    }
  ')
}

# Print the Topic Overview section (metadata, totals, and health summary).
# Params: none
# Example: print_overview
print_overview() {
  local min_isr="${TOPIC_CONFIG[min.insync.replicas]:-}"
  local total_messages=0
  local messages_known=1
  local total_leader_bytes=0
  local sizes_known=0
  local under_replicated=0
  local below_min_isr=0
  local offline=0

  local part leader earliest latest r_count isr_count status size
  for part in "${PARTITIONS[@]}"; do
    leader="${PART_LEADER[$part]:-none}"
    earliest="${EARLIEST_OFFSET[$part]:-}"
    latest="${LATEST_OFFSET[$part]:-}"
    r_count="$(count_csv_items "${PART_REPLICAS[$part]:-}")"
    isr_count="$(count_csv_items "${PART_ISR[$part]:-}")"
    status="$(partition_status "$leader" "$r_count" "$isr_count" "$min_isr")"

    case "$status" in
      OFFLINE) offline=$(( offline + 1 )) ;;
      BELOW-MIN-ISR)
        below_min_isr=$(( below_min_isr + 1 ))
        under_replicated=$(( under_replicated + 1 ))
        ;;
      UNDER-REPLICATED) under_replicated=$(( under_replicated + 1 )) ;;
    esac

    if [[ -n "$earliest" && -n "$latest" ]]; then
      total_messages=$(( total_messages + latest - earliest ))
    else
      messages_known=0
    fi

    size="${REPLICA_BYTES[${leader}:${part}]:-}"
    if [[ -n "$size" ]]; then
      total_leader_bytes=$(( total_leader_bytes + size ))
      sizes_known=1
    fi
  done

  local msg_display="$total_messages"
  if [[ "$messages_known" -eq 0 ]]; then
    msg_display="${total_messages} (partial)"
  fi

  local size_display="-"
  if [[ "$sizes_known" -eq 1 ]]; then
    size_display="$(format_bytes "$total_leader_bytes") (all replicas: $(format_bytes "$TOTAL_REPLICA_BYTES"))"
  fi

  local health="OK"
  if [[ "$offline" -gt 0 || "$below_min_isr" -gt 0 ]]; then
    health="DEGRADED"
  elif [[ "$under_replicated" -gt 0 ]]; then
    health="WARNING"
  fi

  echo "=== Topic Overview ==="
  printf "  %-19s : %s\n" "Topic" "$TOPIC"
  printf "  %-19s : %s\n" "Topic ID" "${TOPIC_ID:--}"
  printf "  %-19s : %s\n" "Partitions" "$PARTITION_COUNT"
  printf "  %-19s : %s\n" "Replication Factor" "$REPLICATION_FACTOR"
  printf "  %-19s : %s\n" "Total Messages" "$msg_display"
  printf "  %-19s : %s\n" "Leader Data Size" "$size_display"
  printf "  %-19s : %s (under-replicated: %d, below-min-isr: %d, offline: %d)\n" \
    "Health" "$health" "$under_replicated" "$below_min_isr" "$offline"
}

# Print the Partitions table showing leader node, replicas, ISR, offsets, size, and status.
# Params: none
# Example: print_partitions
print_partitions() {
  local min_isr="${TOPIC_CONFIG[min.insync.replicas]:-}"

  echo ""
  echo "=== Partitions ==="
  printf "  %-9s  %-18s  %-10s  %-10s  %8s  %8s  %8s  %10s  %s\n" \
    "PARTITION" "LEADER" "REPLICAS" "ISR" "EARLIEST" "LATEST" "MESSAGES" "SIZE" "STATUS"

  local part leader leader_label replicas isr earliest latest msgs size r_count isr_count status
  for part in "${PARTITIONS[@]}"; do
    leader="${PART_LEADER[$part]:-none}"
    if [[ "$leader" == "none" || "$leader" == "-1" ]]; then
      leader_label="none"
    elif [[ -n "${BROKER_HOST[$leader]:-}" ]]; then
      leader_label="${leader} (${BROKER_HOST[$leader]})"
    else
      leader_label="$leader"
    fi

    replicas="${PART_REPLICAS[$part]:--}"
    isr="${PART_ISR[$part]:--}"
    earliest="${EARLIEST_OFFSET[$part]:--}"
    latest="${LATEST_OFFSET[$part]:--}"

    if [[ "$earliest" != "-" && "$latest" != "-" ]]; then
      msgs=$(( latest - earliest ))
    else
      msgs="-"
    fi

    size="$(format_bytes "${REPLICA_BYTES[${leader}:${part}]:--}")"
    r_count="$(count_csv_items "${PART_REPLICAS[$part]:-}")"
    isr_count="$(count_csv_items "${PART_ISR[$part]:-}")"
    status="$(partition_status "$leader" "$r_count" "$isr_count" "$min_isr")"

    printf "  %-9s  %-18s  %-10s  %-10s  %8s  %8s  %8s  %10s  %s\n" \
      "$part" "$leader_label" "$replicas" "$isr" "$earliest" "$latest" "$msgs" "$size" "$status"
  done
}

# Print key effective topic configurations and any explicit topic-level overrides.
# Params: none
# Example: print_configs
print_configs() {
  local cleanup="${TOPIC_CONFIG[cleanup.policy]:--}"
  local min_isr="${TOPIC_CONFIG[min.insync.replicas]:--}"
  local ret_ms="${TOPIC_CONFIG[retention.ms]:-}"
  local ret_bytes="${TOPIC_CONFIG[retention.bytes]:-}"
  local compression="${TOPIC_CONFIG[compression.type]:--}"
  local max_msg="${TOPIC_CONFIG[max.message.bytes]:-}"

  local ret_ms_display="-"
  if [[ -n "$ret_ms" ]]; then
    ret_ms_display="${ret_ms} ($(format_duration_ms "$ret_ms"))"
  fi

  local ret_bytes_display="-"
  if [[ "$ret_bytes" == "-1" ]]; then
    ret_bytes_display="-1 (unlimited)"
  elif [[ -n "$ret_bytes" ]]; then
    ret_bytes_display="${ret_bytes} ($(format_bytes "$ret_bytes"))"
  fi

  local max_msg_display="-"
  if [[ -n "$max_msg" ]]; then
    max_msg_display="${max_msg} ($(format_bytes "$max_msg"))"
  fi

  echo ""
  echo "=== Key Configs ==="
  printf "  %-19s : %s\n" "cleanup.policy" "$cleanup"
  printf "  %-19s : %s\n" "min.insync.replicas" "$min_isr"
  printf "  %-19s : %s\n" "retention.ms" "$ret_ms_display"
  printf "  %-19s : %s\n" "retention.bytes" "$ret_bytes_display"
  printf "  %-19s : %s\n" "compression.type" "$compression"
  printf "  %-19s : %s\n" "max.message.bytes" "$max_msg_display"
  printf "  %-19s : %s\n" "Non-default Configs" "${CONFIG_OVERRIDES:-(none)}"
}

# Query consumer groups and print lag summary for groups referencing this topic.
# Params:
#   $1 - Topic name
# Example: print_consumer_groups my-topic
print_consumer_groups() {
  local topic="$1"
  local raw summary

  raw="$(run_kafka_tool kafka-consumer-groups.sh --describe --all-groups 2>/dev/null | tr -d '\r' || true)"
  summary="$(printf '%s\n' "$raw" | awk -v topic="$topic" '
    $2 == topic && $1 != "GROUP" {
      g = $1
      parts[g]++
      if ($6 ~ /^[0-9]+$/) {
        lag[g] += $6
        has_lag[g] = 1
      }
      if ($7 != "" && $7 != "-") {
        member_key = g SUBSEP $7
        if (!(member_key in seen_member)) {
          seen_member[member_key] = 1
          members[g]++
        }
      }
    }
    END {
      for (g in parts) {
        l = has_lag[g] ? lag[g] : "-"
        m = (g in members) ? members[g] : 0
        printf "%s\t%d\t%s\t%d\n", g, parts[g], l, m
      }
    }
  ' | sort)"

  echo ""
  echo "=== Consumer Groups ==="
  if [[ -z "$summary" ]]; then
    echo "  (none)"
    return
  fi

  printf "  %-36s  %10s  %10s  %14s\n" "GROUP" "PARTITIONS" "TOTAL-LAG" "ACTIVE-MEMBERS"
  local group p_count total_lag active_members
  while IFS=$'\t' read -r group p_count total_lag active_members; do
    printf "  %-36s  %10s  %10s  %14s\n" "$group" "$p_count" "$total_lag" "$active_members"
  done <<< "$summary"
}

# Entrypoint: validate args, fetch topic details, and display formatted report.
# Params:
#   $1 - Topic name (or -h / --help)
# Example: main my-topic
main() {
  local arg="${1:-}"
  if [[ "$arg" == "-h" || "$arg" == "--help" ]]; then
    usage
    exit 0
  fi
  if [[ -z "$arg" ]]; then
    usage >&2
    exit 1
  fi

  TOPIC="$arg"
  echo "[*] Inspecting topic '$TOPIC'..."

  load_topic_describe "$TOPIC"
  load_broker_map
  load_offsets "$TOPIC" -2 EARLIEST_OFFSET
  load_offsets "$TOPIC" -1 LATEST_OFFSET
  load_log_sizes "$TOPIC"
  load_topic_configs "$TOPIC"

  echo ""
  print_overview
  print_partitions
  print_configs
  print_consumer_groups "$TOPIC"
}

main "$@"
