#!/usr/bin/env bash
set -euo pipefail

REPLAY_UNIT="crypto-exchange-itchreplay.service"
OBSERVER_UNIT="crypto-exchange-itch-observer.service"

exec 9>/run/crypto-exchange-replayctl.lock
if ! flock -n 9; then
  echo "another replay control operation is running" >&2
  exit 75
fi

systemctl stop "$OBSERVER_UNIT" 2>/dev/null || true
systemctl stop "$REPLAY_UNIT" 2>/dev/null || true
systemctl is-active crypto-exchange.service || true
