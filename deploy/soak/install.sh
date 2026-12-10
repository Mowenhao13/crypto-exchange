#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
BACKEND="$ROOT/source/backend-final"
STATE_ROOT="/var/lib/crypto-exchange/soak"
ITCH_STATE_ROOT="/var/lib/crypto-exchange/nasdaq-multisymbol-soak"
ITCH_SOURCE="${ITCH_SOURCE:-/var/lib/crypto-exchange/market-data/nasdaq/itch/2025-11-28/S112825-v50.txt.gz}"
ITCH_PARTITION_PLAN="${ITCH_PARTITION_PLAN:-$ITCH_STATE_ROOT/partition-plan.json}"
ITCH_PREPARTITIONED="${ITCH_PREPARTITIONED:-$ITCH_STATE_ROOT/prepartitioned}"
ITCH_PARTITION_COUNT="${ITCH_PARTITION_COUNT:-$(nproc)}"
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

upsert_env() {
  local key="$1"
  local value="$2"
  if grep -q "^${key}=" /etc/crypto-exchange/soak.env; then
    sed -i "s#^${key}=.*#${key}=${value}#" /etc/crypto-exchange/soak.env
  else
    printf '%s=%s\n' "$key" "$value" >>/etc/crypto-exchange/soak.env
  fi
}

upsert_env EXCHANGE_MARKETS ""
upsert_env EXCHANGE_MARKETS_FILE "$ITCH_STATE_ROOT/markets.list"
upsert_env EXCHANGE_DATA_DIR "$ITCH_STATE_ROOT/exchange"
upsert_env EXCHANGE_INGEST_SOCKET "$ITCH_STATE_ROOT/ingest.sock"
upsert_env EXCHANGE_SNAPSHOT_INTERVAL "30m"
upsert_env EXCHANGE_SOAK_USER_START_ID "2000"
upsert_env EXCHANGE_SOAK_USER_COUNT "1"
upsert_env EXCHANGE_DEMO_ACCOUNT_BALANCE "9000000000000000000"
upsert_env EXCHANGE_SOAK_DISABLE_MYSQL_CONSUMER "true"
upsert_env EXCHANGE_ACCOUNT_BATCH_QUEUE_DEPTH "65536"
upsert_env EXCHANGE_ACCOUNT_BATCH_SIZE "512"
upsert_env EXCHANGE_ACCOUNT_BATCH_DELAY "250us"
upsert_env EXCHANGE_ACCOUNT_BATCH_TIMEOUT "30s"
upsert_env EXCHANGE_ACCOUNT_HISTORY_LIMIT "131072"
upsert_env EXCHANGE_ACCOUNT_SNAPSHOT_INTERVAL "30m"
upsert_env EXCHANGE_ACCOUNT_BALANCE_PROJECTION_INTERVAL "250ms"
upsert_env EXCHANGE_ACCOUNT_PROJECTION_DRAIN_TIMEOUT "30s"
upsert_env EXCHANGE_ACCOUNT_WAL_SEGMENT_BYTES "67108864"
upsert_env EXCHANGE_BATCH_POOL_WORKERS "4096"
upsert_env EXCHANGE_BATCH_POOL_BURST_WORKERS "2048"
upsert_env EXCHANGE_BATCH_POOL_QUEUE_DEPTH "65536"
upsert_env EXCHANGE_BATCH_POOL_WARM_WORKERS "64"
upsert_env EXCHANGE_OUTBOX_WRITE_BATCH_SIZE "1024"
upsert_env EXCHANGE_PERSISTENCE_SHARDS "32"
upsert_env EXCHANGE_PRIVATE_DATA_ENABLED "false"
upsert_env EXCHANGE_PARTITION_PLAN "$ITCH_STATE_ROOT/partition-plan.json"
upsert_env EXCHANGE_SEED_MARKET_ASSETS "true"
upsert_env EXCHANGE_SEQUENCER_MAX_BATCH "8192"
upsert_env EXCHANGE_SEQUENCER_MAX_BATCH_BYTES "4194304"
upsert_env EXCHANGE_SEQUENCER_MAX_DELAY "5ms"
upsert_env EXCHANGE_SEQUENCER_COMMIT_DELAY "1ms"
upsert_env EXCHANGE_SEQUENCER_REQUEST_QUEUE_DEPTH "131072"
upsert_env EXCHANGE_SEQUENCER_MAX_IN_FLIGHT "131072"
upsert_env EXCHANGE_SEQUENCER_APPLY_QUEUE_DEPTH "16"
upsert_env EXCHANGE_SEQUENCER_SKIP_IDLE_ADVANCE "true"
upsert_env EXCHANGE_ORDER_POOL_CAPACITY "0"
upsert_env GOGC "200"
upsert_env GOMEMLIMIT "4GiB"
sed -i '/^EXCHANGE_LIGHTWEIGHT_MARKETS=/d' /etc/crypto-exchange/soak.env
sed -i '/^EXCHANGE_LIGHTWEIGHT_EVENT_QUEUE=/d' /etc/crypto-exchange/soak.env
sed -i '/^EXCHANGE_SOAK_BYPASS_ACCOUNTS=/d' /etc/crypto-exchange/soak.env
sed -i '/^EXCHANGE_ACCOUNT_DURABLE_ENABLED=/d' /etc/crypto-exchange/soak.env
sed -i '/^EXCHANGE_UNIFIED_COMMAND_WAL=/d' /etc/crypto-exchange/soak.env
sed -i '/^EXCHANGE_ACCOUNT_DURABLE_QUEUE_DEPTH=/d' /etc/crypto-exchange/soak.env
sed -i '/^EXCHANGE_ACCOUNT_DURABLE_BATCH_SIZE=/d' /etc/crypto-exchange/soak.env
sed -i '/^EXCHANGE_ACCOUNT_DURABLE_BATCH_DELAY=/d' /etc/crypto-exchange/soak.env
sed -i '/^EXCHANGE_ACCOUNT_PROJECTION_CURSOR_INTERVAL=/d' /etc/crypto-exchange/soak.env
sed -i '/^EXCHANGE_ACCOUNT_PROJECTION_BATCH_SIZE=/d' /etc/crypto-exchange/soak.env
sed -i '/^EXCHANGE_ACCOUNT_PROJECTION_MAX_LAG=/d' /etc/crypto-exchange/soak.env
sed -i '/^EXCHANGE_ACCOUNT_PROJECTION_LOW_WATERMARK=/d' /etc/crypto-exchange/soak.env
sed -i '/^EXCHANGE_ACCOUNT_PROJECTION_REJECT_OVERLOAD=/d' /etc/crypto-exchange/soak.env
sed -i '/^EXCHANGE_ACCOUNT_COMPACT_BALANCE_PROJECTION=/d' /etc/crypto-exchange/soak.env
sed -i '/^EXCHANGE_ACCOUNT_SNAPSHOT_PROJECTION_TIMEOUT=/d' /etc/crypto-exchange/soak.env
sed -i '/^EXCHANGE_ACCOUNT_WAL_APPEND_TIMEOUT=/d' /etc/crypto-exchange/soak.env
sed -i '/^EXCHANGE_ASYNC_ACCOUNT_CLEARING=/d' /etc/crypto-exchange/soak.env
sed -i '/^EXCHANGE_CLEARING_BATCH_SIZE=/d' /etc/crypto-exchange/soak.env
sed -i '/^EXCHANGE_OUTBOX_PERSIST_NON_TERMINAL_ORDERS=/d' /etc/crypto-exchange/soak.env

(
  cd "$BACKEND"
  go build -trimpath -ldflags="-s -w" -o /usr/local/bin/crypto-exchange ./cmd/exchange
  go build -trimpath -ldflags="-s -w" -o /usr/local/bin/crypto-exchange-soakload ./cmd/soakload
  go build -trimpath -ldflags="-s -w" -o /usr/local/bin/crypto-exchange-itchreplay ./cmd/itchreplay
  go build -trimpath -ldflags="-s -w" -o /usr/local/bin/crypto-exchange-itchmarkets ./cmd/itchmarkets
  go build -trimpath -ldflags="-s -w" -o /usr/local/bin/crypto-exchange-itchpartitions ./cmd/itchpartitions
  go build -trimpath -ldflags="-s -w" -o /usr/local/bin/crypto-exchange-itchsplit ./cmd/itchsplit
  go build -trimpath -ldflags="-s -w" -o /usr/local/bin/crypto-exchange-replayctl ./cmd/replayctl
)

if [[ ! -s "$ITCH_STATE_ROOT/markets.list" ]]; then
  /usr/local/bin/crypto-exchange-itchmarkets \
    -source "$ITCH_SOURCE" \
    -output "$ITCH_STATE_ROOT/markets.list"
  chown crypto-exchange:crypto-exchange "$ITCH_STATE_ROOT/markets.list"
fi

if [[ ! -s "$ITCH_PARTITION_PLAN" || "${ITCH_REBUILD_PARTITION_PLAN:-false}" == "true" ]]; then
  /usr/local/bin/crypto-exchange-itchpartitions \
    -source "$ITCH_SOURCE" \
    -partitions "$ITCH_PARTITION_COUNT" \
    -output "$ITCH_PARTITION_PLAN"
  chown crypto-exchange:crypto-exchange "$ITCH_PARTITION_PLAN"
fi

if [[ ! -s "$ITCH_PREPARTITIONED/manifest.json" ]]; then
  /usr/local/bin/crypto-exchange-itchsplit \
    -source "$ITCH_SOURCE" \
    -partition-plan "$ITCH_PARTITION_PLAN" \
    -output "$ITCH_PREPARTITIONED"
fi
chown -R crypto-exchange:crypto-exchange "$ITCH_PREPARTITIONED"

install -m 0755 "$ROOT/deploy/soak/observe.sh" /usr/local/libexec/crypto-exchange-soak-observe
install -m 0755 "$ROOT/deploy/soak/replay-safe-start.sh" /usr/local/libexec/crypto-exchange-replay-safe-start
install -m 0755 "$ROOT/deploy/soak/replay-stop.sh" /usr/local/libexec/crypto-exchange-replay-stop
install -m 0644 "$ROOT/deploy/systemd/crypto-exchange.service" "$SYSTEMD_ROOT/crypto-exchange.service"
install -m 0644 "$ROOT/deploy/systemd/crypto-exchange-soakload.service" "$SYSTEMD_ROOT/crypto-exchange-soakload.service"
install -m 0644 "$ROOT/deploy/systemd/crypto-exchange-soak-observer.service" "$SYSTEMD_ROOT/crypto-exchange-soak-observer.service"
install -m 0644 "$ROOT/deploy/systemd/crypto-exchange-itchreplay.service" "$SYSTEMD_ROOT/crypto-exchange-itchreplay.service"
install -m 0644 "$ROOT/deploy/systemd/crypto-exchange-itch-observer.service" "$SYSTEMD_ROOT/crypto-exchange-itch-observer.service"
install -m 0644 "$ROOT/deploy/systemd/crypto-exchange-replayctl.service" "$SYSTEMD_ROOT/crypto-exchange-replayctl.service"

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
systemctl enable crypto-exchange-replayctl.service
systemctl restart crypto-exchange-replayctl.service
systemctl restart crypto-exchange-monitoring.service

echo "installed crypto-exchange observability and soak units"
