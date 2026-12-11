#!/usr/bin/env bash
set -uo pipefail

STATE_ROOT="${1:-/data/crypto-exchange-data/soak}"
DURATION_SECONDS="${2:-28800}"
SAMPLE_SECONDS="${3:-30}"
APP_UNIT="crypto-exchange.service"
SOAK_UNIT="${SOAK_UNIT:-crypto-exchange-soakload.service}"
APP_METRICS="http://127.0.0.1:39090"
SOAK_METRICS="http://127.0.0.1:39091"
PROMETHEUS="http://127.0.0.1:9090"

mkdir -p "$STATE_ROOT"
for _ in $(seq 1 120); do
  if [[ -L "$STATE_ROOT/current" ]]; then
    break
  fi
  sleep 1
done
RUN_DIR="$(readlink -f "$STATE_ROOT/current")"
if [[ -z "$RUN_DIR" || ! -d "$RUN_DIR" ]]; then
  echo "soak run directory is unavailable under $STATE_ROOT" >&2
  exit 1
fi

mkdir -p "$RUN_DIR/profiles"
SAMPLES="$RUN_DIR/observer.jsonl"
ERROR_LOG="$RUN_DIR/observer-errors.log"
touch "$SAMPLES" "$ERROR_LOG"

service_json() {
  local unit="$1"
  systemctl show "$unit" \
    -p ActiveState \
    -p SubState \
    -p Result \
    -p MainPID \
    -p NRestarts \
    -p MemoryCurrent \
    -p MemoryPeak \
    -p CPUUsageNSec \
    -p TasksCurrent 2>/dev/null |
    jq -Rn '[inputs | capture("^(?<k>[^=]+)=(?<v>.*)$") | {(.k): .v}] | add // {}'
}

http_code() {
  curl -sS -o /dev/null -w '%{http_code}' --max-time 3 "$1" 2>/dev/null || printf '000'
}

load_values() {
  awk '{printf "%s %s %s\n", $1, $2, $3}' /proc/loadavg 2>/dev/null || printf '0 0 0\n'
}

json_or_default() {
  local value="$1"
  local fallback="$2"
  if [[ -n "$value" ]] && jq -e . >/dev/null 2>&1 <<<"$value"; then
    printf '%s' "$value"
  else
    printf '%s' "$fallback"
  fi
}

disk_usage() {
  df -P /data/crypto-exchange-data | awk 'NR==2 {gsub("%", "", $5); printf "%s %s %s %s\n", $2, $3, $4, $5}'
}

capture_profiles() {
  local sample="$1"
  if (( sample % 240 == 0 )); then
    curl -fsS --max-time 25 "$APP_METRICS/debug/pprof/profile?seconds=10" \
      -o "$RUN_DIR/profiles/app-cpu-${sample}.pprof" 2>>"$ERROR_LOG" || true
    curl -fsS --max-time 25 "$SOAK_METRICS/debug/pprof/profile?seconds=10" \
      -o "$RUN_DIR/profiles/soak-cpu-${sample}.pprof" 2>>"$ERROR_LOG" || true
  fi
  if (( sample % 120 == 0 )); then
    curl -fsS --max-time 10 "$APP_METRICS/debug/pprof/heap" \
      -o "$RUN_DIR/profiles/app-heap-${sample}.pprof" 2>>"$ERROR_LOG" || true
    curl -fsS --max-time 10 "$SOAK_METRICS/debug/pprof/heap" \
      -o "$RUN_DIR/profiles/soak-heap-${sample}.pprof" 2>>"$ERROR_LOG" || true
    curl -fsS --max-time 10 "$APP_METRICS/metrics" \
      -o "$RUN_DIR/profiles/app-metrics-${sample}.prom" 2>>"$ERROR_LOG" || true
    curl -fsS --max-time 10 "$SOAK_METRICS/metrics" \
      -o "$RUN_DIR/profiles/soak-metrics-${sample}.prom" 2>>"$ERROR_LOG" || true
  fi
}

systemd-analyze verify /etc/systemd/system/crypto-exchange.service \
  >"$RUN_DIR/systemd-verify.log" 2>&1 || true
systemctl status "$APP_UNIT" "$SOAK_UNIT" --no-pager --full \
  >"$RUN_DIR/systemd-start.log" 2>&1 || true

deadline=$(( $(date +%s) + DURATION_SECONDS ))
sample=0
last_journal_ts="$(date --iso-8601=seconds)"

while (( $(date +%s) < deadline )); do
  timestamp="$(date --iso-8601=seconds)"
  app="$(service_json "$APP_UNIT")"
  soak="$(service_json "$SOAK_UNIT")"
  read -r load1 load5 load15 < <(load_values)
  read -r disk_total_kb disk_used_kb disk_avail_kb disk_used_pct < <(disk_usage)
  app_ready_code="$(http_code "$APP_METRICS/readyz")"
  soak_ready_code="$(http_code "$SOAK_METRICS/readyz")"
  app_status="$(curl -fsS --max-time 3 "$APP_METRICS/status" 2>/dev/null | jq -c . 2>/dev/null || printf 'null')"
  soak_status="$(curl -fsS --max-time 3 "$SOAK_METRICS/status" 2>/dev/null | jq -c . 2>/dev/null || printf 'null')"
  prom_targets="$(
    curl -fsS --max-time 5 --get \
      --data-urlencode 'query=up{job=~"crypto-exchange.*"}' \
      "$PROMETHEUS/api/v1/query" 2>/dev/null |
      jq -c '.data.result // []' 2>/dev/null || printf '[]'
  )"
  journal_errors="$(
    journalctl --since "$last_journal_ts" -u "$APP_UNIT" -u "$SOAK_UNIT" \
      --no-pager -p warning -o json 2>/dev/null |
      jq -sc 'map({unit: ._SYSTEMD_UNIT, timestamp: .__REALTIME_TIMESTAMP, message: .MESSAGE}) | .[-50:]' 2>/dev/null
  )"
  journal_errors="$(json_or_default "$journal_errors" '[]')"
  last_journal_ts="$timestamp"

  jq -cn \
    --arg timestamp "$timestamp" \
    --argjson app "$app" \
    --argjson soak "$soak" \
    --argjson app_status "$app_status" \
    --argjson soak_status "$soak_status" \
    --arg app_ready_code "$app_ready_code" \
    --arg soak_ready_code "$soak_ready_code" \
    --argjson prom_targets "$prom_targets" \
    --argjson journal_errors "$journal_errors" \
    --arg load1 "$load1" \
    --arg load5 "$load5" \
    --arg load15 "$load15" \
    --arg disk_total_kb "$disk_total_kb" \
    --arg disk_used_kb "$disk_used_kb" \
    --arg disk_avail_kb "$disk_avail_kb" \
    --arg disk_used_pct "$disk_used_pct" \
    '{
      timestamp: $timestamp,
      app: $app,
      soak: $soak,
      app_ready_http: ($app_ready_code | tonumber),
      soak_ready_http: ($soak_ready_code | tonumber),
      app_status: $app_status,
      soak_status: $soak_status,
      prometheus_targets: $prom_targets,
      journal_errors: $journal_errors,
      host: {
        load_1: ($load1 | tonumber),
        load_5: ($load5 | tonumber),
        load_15: ($load15 | tonumber),
        disk_total_kb: ($disk_total_kb | tonumber),
        disk_used_kb: ($disk_used_kb | tonumber),
        disk_avail_kb: ($disk_avail_kb | tonumber),
        disk_used_pct: ($disk_used_pct | tonumber)
      }
    }' >>"$SAMPLES"

  capture_profiles "$sample"
  sample=$((sample + 1))
  sleep "$SAMPLE_SECONDS"
done

systemctl status "$APP_UNIT" "$SOAK_UNIT" --no-pager --full \
  >"$RUN_DIR/systemd-end.log" 2>&1 || true
journalctl -u "$APP_UNIT" --no-pager -o short-iso-precise \
  >"$RUN_DIR/journal-app.log" 2>&1 || true
journalctl -u "$SOAK_UNIT" --no-pager -o short-iso-precise \
  >"$RUN_DIR/journal-soak.log" 2>&1 || true

jq -s '
  {
    samples: length,
    first: (if length > 0 then .[0] else null end),
    last: (if length > 0 then .[-1] else null end),
    journal_error_count: (map(.journal_errors | length) | add // 0),
    restart_count: ((if length > 0 then .[-1].app.NRestarts | tonumber else 0 end) +
                    (if length > 0 then .[-1].soak.NRestarts | tonumber else 0 end))
  }
' "$SAMPLES" >"$RUN_DIR/observer-summary.json"
