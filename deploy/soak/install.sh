#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
BACKEND="$ROOT/source/backend-final"
STATE_ROOT="/var/lib/crypto-exchange/soak"
ITCH_STATE_ROOT="/var/lib/crypto-exchange/nasdaq-itch-soak"
SYSTEMD_ROOT="/etc/systemd/system"
MONITORING_ROOT="/opt/crypto-exchange/monitoring"

if [[ "$(id -u)" -ne 0 ]]; then
  echo "run as root" >&2
  exit 1
fi

id crypto-exchange >/dev/null
install -d -o crypto-exchange -g crypto-exchange -m 0750 "$STATE_ROOT"
install -d -o crypto-exchange -g crypto-exchange -m 0750 "$STATE_ROOT/runs" "$STATE_ROOT/exchange"
install -d -o crypto-exchange -g crypto-exchange -m 0750 "$ITCH_STATE_ROOT"
install -d -o crypto-exchange -g crypto-exchange -m 0750 "$ITCH_STATE_ROOT/runs" "$ITCH_STATE_ROOT/exchange"
install -d -m 0755 /usr/local/libexec

if [[ ! -f /etc/crypto-exchange/soak.env ]]; then
  install -o root -g crypto-exchange -m 0640 "$ROOT/deploy/soak/soak.env.example" /etc/crypto-exchange/soak.env
  key="$(openssl rand -hex 32)"
  sed -i "s/replace-with-at-least-32-random-characters/$key/" /etc/crypto-exchange/soak.env
fi

(
  cd "$BACKEND"
  go build -trimpath -ldflags="-s -w" -o /usr/local/bin/crypto-exchange ./cmd/exchange
  go build -trimpath -ldflags="-s -w" -o /usr/local/bin/crypto-exchange-soakload ./cmd/soakload
  go build -trimpath -ldflags="-s -w" -o /usr/local/bin/crypto-exchange-itchreplay ./cmd/itchreplay
)

install -m 0755 "$ROOT/deploy/soak/observe.sh" /usr/local/libexec/crypto-exchange-soak-observe
install -m 0644 "$ROOT/deploy/systemd/crypto-exchange.service" "$SYSTEMD_ROOT/crypto-exchange.service"
install -m 0644 "$ROOT/deploy/systemd/crypto-exchange-soakload.service" "$SYSTEMD_ROOT/crypto-exchange-soakload.service"
install -m 0644 "$ROOT/deploy/systemd/crypto-exchange-soak-observer.service" "$SYSTEMD_ROOT/crypto-exchange-soak-observer.service"
install -m 0644 "$ROOT/deploy/systemd/crypto-exchange-itchreplay.service" "$SYSTEMD_ROOT/crypto-exchange-itchreplay.service"
install -m 0644 "$ROOT/deploy/systemd/crypto-exchange-itch-observer.service" "$SYSTEMD_ROOT/crypto-exchange-itch-observer.service"

install -d "$MONITORING_ROOT/prometheus/rules"
install -d "$MONITORING_ROOT/grafana/dashboards"
install -m 0644 "$ROOT/deploy/monitoring/compose.yaml" "$MONITORING_ROOT/compose.yaml"
install -m 0644 "$ROOT/deploy/monitoring/prometheus/prometheus.yml" "$MONITORING_ROOT/prometheus/prometheus.yml"
install -m 0644 "$ROOT/deploy/monitoring/prometheus/rules/crypto-exchange.yml" "$MONITORING_ROOT/prometheus/rules/crypto-exchange.yml"
install -m 0644 "$ROOT/deploy/monitoring/grafana/dashboards/crypto-exchange-soak.json" "$MONITORING_ROOT/grafana/dashboards/crypto-exchange-soak.json"

systemctl daemon-reload
systemctl enable crypto-exchange.service
systemctl disable --now crypto-exchange-soakload.service crypto-exchange-soak-observer.service 2>/dev/null || true
systemctl enable crypto-exchange-itchreplay.service
systemctl enable crypto-exchange-itch-observer.service
systemctl restart crypto-exchange-monitoring.service

echo "installed crypto-exchange observability and soak units"
