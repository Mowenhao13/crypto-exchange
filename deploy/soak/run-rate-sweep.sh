#!/usr/bin/env bash
set -euo pipefail

RATES="${RATES:-15000 30000 60000 100000}"
WARMUP_SECONDS="${WARMUP_SECONDS:-60}"
STAGE_SECONDS="${STAGE_SECONDS:-180}"
SAMPLE_SECONDS="${SAMPLE_SECONDS:-15}"
BATCH_SIZE="${BATCH_SIZE:-128}"
MAX_BATCH_COMMANDS="${MAX_BATCH_COMMANDS:-64}"
MAX_INFLIGHT_COMMANDS="${MAX_INFLIGHT_COMMANDS:-16384}"
BATCH_DELAY="${BATCH_DELAY:-1ms}"
PROFILE_SECONDS="${PROFILE_SECONDS:-5}"
STATE_ROOT="${REPLAY_STATE_ROOT:-/data/crypto-exchange-data/nasdaq-multisymbol-soak}"
OUTPUT_ROOT="${RATE_SWEEP_OUTPUT_ROOT:-/data/crypto-exchange-data/benchmarks/nasdaq-rate-sweep}"
EXCHANGE_METRICS="${EXCHANGE_METRICS:-http://127.0.0.1:39090}"
REPLAY_METRICS="${REPLAY_METRICS:-http://127.0.0.1:39091}"
PROMETHEUS="${PROMETHEUS:-http://127.0.0.1:9090}"
START_SCRIPT="${REPLAY_START_SCRIPT:-/usr/local/libexec/crypto-exchange-replay-safe-start}"
RATE_ENV="${REPLAY_RATE_ENV:-/etc/crypto-exchange/replay-rate.env}"
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
OUTPUT_DIR="$OUTPUT_ROOT/$STAMP"

if [[ "$(id -u)" -ne 0 ]]; then
  echo "run as root" >&2
  exit 1
fi

wait_http() {
  local url="$1"
  local deadline="$2"
  for _ in $(seq 1 "$deadline"); do
    if curl -fsS --max-time 2 "$url" >/dev/null; then
      return 0
    fi
    sleep 1
  done
  return 1
}

prom_query() {
  curl -fsS --max-time 10 --get \
    --data-urlencode "query=$1" \
    "$PROMETHEUS/api/v1/query"
}

capture_target() {
  local target="$1"
  local output="$2"
  curl -fsS --max-time 10 "$target/metrics" -o "$output" 2>/dev/null || true
  curl -fsS --max-time 10 "$target/status" -o "${output%.prom}.status.json" 2>/dev/null || true
  curl -sS --max-time 10 -o /dev/null -w '%{http_code}\n' "$target/readyz" >"${output%.prom}.ready-code" 2>/dev/null || true
}

capture_summary() {
  local dir="$1"
  local mode="$2"
  local -A queries=(
    [commands_per_second]='sum(rate(crypto_exchange_itch_commands_total[30s]))'
    [messages_per_second]='sum(rate(crypto_exchange_itch_messages_total[30s]))'
    [command_rate_target]='max(crypto_exchange_itch_command_rate)'
    [average_command_rate]='max(crypto_exchange_itch_average_command_rate)'
    [active_cancel_rate]='max(crypto_exchange_itch_active_cancel_rate)'
    [passive_cancel_rate]='max(crypto_exchange_itch_passive_cancel_rate)'
    [itch_errors_total]='sum(crypto_exchange_itch_errors_total)'
    [itch_overload_retries_total]='sum(crypto_exchange_itch_overload_retries_total)'
    [batch_p99_seconds]='histogram_quantile(0.99, sum(rate(crypto_exchange_itch_batch_duration_seconds_bucket[5m])) by (le))'
    [batch_p95_seconds]='histogram_quantile(0.95, sum(rate(crypto_exchange_itch_batch_duration_seconds_bucket[5m])) by (le))'
    [app_rss_bytes]='process_resident_memory_bytes{job="crypto-exchange"}'
    [replay_rss_bytes]='process_resident_memory_bytes{job="crypto-exchange-soak"}'
    [process_cpu_cores]='sum(rate(process_cpu_seconds_total{job=~"crypto-exchange.*"}[30s]))'
    [goroutines]='sum(go_goroutine_count{job=~"crypto-exchange.*"})'
    [golang_heap_used_bytes]='sum(go_memory_used_bytes{job=~"crypto-exchange.*",go_memory_type="other"})'
    [golang_stack_used_bytes]='sum(go_memory_used_bytes{job=~"crypto-exchange.*",go_memory_type="stack"})'
    [golang_gc_goal_bytes]='sum(go_memory_gc_goal_bytes{job=~"crypto-exchange.*"})'
    [golang_memory_limit_bytes]='sum(go_memory_limit_bytes{job=~"crypto-exchange.*"})'
    [golang_allocated_bytes_per_second]='sum(rate(go_memory_allocated_bytes_total{job=~"crypto-exchange.*"}[30s]))'
    [golang_allocations_per_second]='sum(rate(go_memory_allocations_total{job=~"crypto-exchange.*"}[30s]))'
    [sequencer_in_flight]='max(crypto_exchange_sequencer_in_flight)'
    [sequencer_ingress_depth]='max(crypto_exchange_sequencer_ingress_queue_depth)'
    [sequencer_ordering_depth]='max(crypto_exchange_sequencer_ordering_queue_depth)'
    [replay_queue_depth]='max(crypto_exchange_itch_queue_depth)'
    [replay_pool_workers]='max(crypto_exchange_itch_pool_workers)'
    [active_markets]='max(crypto_exchange_market_active)'
    [active_orders]='max(crypto_exchange_market_orders_active_total)'
    [outbox_backlog]='max(crypto_exchange_outbox_backlog_records)'
    [kafka_cursor_lag]='max(crypto_exchange_kafka_dispatcher_cursor_lag)'
    [account_projection_lag]='max(crypto_exchange_account_projection_lag)'
    [account_projection_lag_seconds]='max(crypto_exchange_account_projection_lag_seconds)'
    [account_projection_errors_total]='sum(crypto_exchange_account_projection_errors_total)'
    [targets_up]='sum(up{job=~"crypto-exchange.*"})'
  )
  local json="$dir/summary-${mode}.json"
  printf '{}\n' >"$json"
  for name in "${!queries[@]}"; do
    response="$(prom_query "${queries[$name]}" 2>/dev/null || printf '{}')"
    value="$(jq -c '.data.result // []' <<<"$response" 2>/dev/null || printf '[]')"
    jq --arg name "$name" --argjson value "$value" '.[$name] = $value' "$json" >"${json}.new"
    mv "${json}.new" "$json"
  done
}

capture_runtime() {
  local dir="$1"
  local label="$2"
  {
    date --iso-8601=seconds
    printf '\n--- memory ---\n'
    cat /proc/meminfo
    printf '\n--- load ---\n'
    cat /proc/loadavg
    printf '\n--- disk ---\n'
    df -h /data/crypto-exchange-data /data/nasdaq
    printf '\n--- systemd ---\n'
    systemctl show crypto-exchange.service crypto-exchange-itchreplay.service crypto-exchange-itch-observer.service \
      -p ActiveState -p SubState -p MainPID -p NRestarts -p MemoryCurrent -p MemoryPeak -p CPUUsageNSec -p TasksCurrent
    printf '\n--- processes ---\n'
    ps -eo pid,ppid,user,stat,pcpu,pmem,rss,vsz,nlwp,comm,args --sort=-rss |
      grep -E 'crypto-exchange|mysqld|clickhouse|kafka|prometheus|grafana|kafka_exporter|^ *PID' | head -80
  } >"$dir/runtime-${label}.txt"
  capture_target "$EXCHANGE_METRICS" "$dir/exchange-metrics-${label}.prom"
  capture_target "$REPLAY_METRICS" "$dir/replay-metrics-${label}.prom"
}

mkdir -p "$OUTPUT_DIR"
printf '%s\n' "rates=$RATES warmup=$WARMUP_SECONDS stage=$STAGE_SECONDS sample=$SAMPLE_SECONDS batch_size=$BATCH_SIZE max_batch_commands=$MAX_BATCH_COMMANDS" | tee "$OUTPUT_DIR/run.txt"

for rate in $RATES; do
  stage_dir="$OUTPUT_DIR/$rate"
  mkdir -p "$stage_dir"
  printf 'REPLAY_RATE=%s\nREPLAY_BATCH_SIZE=%s\nREPLAY_MAX_BATCH_COMMANDS=%s\nREPLAY_MAX_INFLIGHT_COMMANDS=%s\nREPLAY_BATCH_DELAY=%s\n' \
    "$rate" "$BATCH_SIZE" "$MAX_BATCH_COMMANDS" "$MAX_INFLIGHT_COMMANDS" "$BATCH_DELAY" >"$stage_dir/replay-rate.env"
  install -o root -g crypto-exchange -m 0640 "$stage_dir/replay-rate.env" "$RATE_ENV"

  printf 'starting rate=%s\n' "$rate" | tee -a "$OUTPUT_DIR/run.txt"
  REPLAY_ARCHIVE_KEEP=20 "$START_SCRIPT" >"$stage_dir/replay-safe-start.log" 2>&1
  wait_http "$EXCHANGE_METRICS/readyz" 180
  wait_http "$REPLAY_METRICS/readyz" 120
  sleep "$WARMUP_SECONDS"

  capture_runtime "$stage_dir" "warm"
  capture_summary "$stage_dir" "warm"

  elapsed=0
  sample=0
  while (( elapsed < STAGE_SECONDS )); do
    sleep "$SAMPLE_SECONDS"
    elapsed=$((elapsed + SAMPLE_SECONDS))
    sample=$((sample + 1))
    capture_runtime "$stage_dir" "sample-${sample}"
    capture_summary "$stage_dir" "sample-${sample}"
  done

  capture_runtime "$stage_dir" "final"
  capture_summary "$stage_dir" "final"
  if (( PROFILE_SECONDS > 0 )); then
    curl -fsS --max-time 30 "$EXCHANGE_METRICS/debug/pprof/heap" -o "$stage_dir/exchange-heap-final.pprof" 2>/dev/null || true
    curl -fsS --max-time 30 "$REPLAY_METRICS/debug/pprof/heap" -o "$stage_dir/replay-heap-final.pprof" 2>/dev/null || true
    curl -fsS --max-time $((PROFILE_SECONDS + 20)) "$EXCHANGE_METRICS/debug/pprof/profile?seconds=${PROFILE_SECONDS}" -o "$stage_dir/exchange-cpu-final.pprof" 2>/dev/null || true
    curl -fsS --max-time $((PROFILE_SECONDS + 20)) "$REPLAY_METRICS/debug/pprof/profile?seconds=${PROFILE_SECONDS}" -o "$stage_dir/replay-cpu-final.pprof" 2>/dev/null || true
  fi
  run_dir="$(readlink -f "$STATE_ROOT/current" 2>/dev/null || true)"
  printf '%s\n' "$run_dir" >"$stage_dir/source-run-dir.txt"
  if [[ -n "$run_dir" && -f "$run_dir/status.jsonl" ]]; then
    tail -n 2000 "$run_dir/status.jsonl" >"$stage_dir/status-tail.jsonl"
  fi
  if [[ -n "$run_dir" && -f "$run_dir/observer.jsonl" ]]; then
    tail -n 2000 "$run_dir/observer.jsonl" >"$stage_dir/observer-tail.jsonl"
  fi
  printf 'completed rate=%s\n' "$rate" | tee -a "$OUTPUT_DIR/run.txt"
done

printf '%s\n' "$OUTPUT_DIR" >"$OUTPUT_ROOT/latest.txt"
printf 'rate sweep complete: %s\n' "$OUTPUT_DIR"
