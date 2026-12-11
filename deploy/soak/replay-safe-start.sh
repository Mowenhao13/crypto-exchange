#!/usr/bin/env bash
set -euo pipefail

STATE_ROOT="${REPLAY_STATE_ROOT:-/data/crypto-exchange-data/nasdaq-multisymbol-soak}"
EXCHANGE_UNIT="crypto-exchange.service"
REPLAY_UNIT="crypto-exchange-itchreplay.service"
OBSERVER_UNIT="crypto-exchange-itch-observer.service"
EXCHANGE_METRICS="${EXCHANGE_METRICS:-http://127.0.0.1:39090}"
REPLAY_METRICS="${REPLAY_METRICS:-http://127.0.0.1:39091}"
ARCHIVE_KEEP="${REPLAY_ARCHIVE_KEEP:-3}"

exec 9>/run/crypto-exchange-replayctl.lock
if ! flock -n 9; then
  echo "another replay control operation is running" >&2
  exit 75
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

systemctl stop "$OBSERVER_UNIT" 2>/dev/null || true
systemctl stop "$REPLAY_UNIT" 2>/dev/null || true
systemctl stop "$EXCHANGE_UNIT" 2>/dev/null || true

stamp="$(date -u +%Y%m%dT%H%M%SZ)"
exchange_dir="$STATE_ROOT/exchange"
if [[ -d "$exchange_dir" ]]; then
  archive="$STATE_ROOT/exchange.archive-$stamp"
  mv "$exchange_dir" "$archive"
  chown -R crypto-exchange:crypto-exchange "$archive"
fi
install -d -o crypto-exchange -g crypto-exchange -m 0750 "$exchange_dir"

systemctl reset-failed "$EXCHANGE_UNIT" "$REPLAY_UNIT" "$OBSERVER_UNIT" 2>/dev/null || true
systemctl start "$EXCHANGE_UNIT"
if ! wait_http "$EXCHANGE_METRICS/readyz" 180; then
  journalctl -u "$EXCHANGE_UNIT" -n 80 --no-pager >&2 || true
  exit 1
fi

systemctl start "$REPLAY_UNIT"
if ! wait_http "$REPLAY_METRICS/readyz" 120; then
  journalctl -u "$REPLAY_UNIT" -n 80 --no-pager >&2 || true
  exit 1
fi

systemctl start "$OBSERVER_UNIT"

mapfile -t archives < <(
  find "$STATE_ROOT" -maxdepth 1 -type d -name 'exchange.archive-*' -printf '%f\n' |
    sort
)
if (( ${#archives[@]} > ARCHIVE_KEEP )); then
  remove_count=$(( ${#archives[@]} - ARCHIVE_KEEP ))
  for ((i = 0; i < remove_count; i++)); do
    archive="$STATE_ROOT/${archives[$i]}"
    find "$archive" -depth -delete
  done
fi

systemctl is-active "$EXCHANGE_UNIT" "$REPLAY_UNIT" "$OBSERVER_UNIT"
