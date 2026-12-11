#!/usr/bin/env bash
set -euo pipefail

DATA_ROOT="/data/crypto-exchange-data"
NASDAQ_SOURCE="/data/nasdaq/2025-11-28/S112825-v50.txt.gz"
GRAFANA_URL="http://mowenhao.tailb3fb0f.ts.net:3001"
PROMETHEUS_URL="http://127.0.0.1:9090"
KAFKA_BOOTSTRAP="127.0.0.1:9092"
failures=0

pass() { printf 'PASS  %s\n' "$*"; }
fail() { printf 'FAIL  %s\n' "$*" >&2; failures=$((failures + 1)); }
check() {
  local name="$1"
  shift
  if "$@" >/dev/null 2>&1; then pass "$name"; else fail "$name"; fi
}

check "mysql service" systemctl is-active --quiet mysql
check "clickhouse service" systemctl is-active --quiet clickhouse-server
check "kafka service" systemctl is-active --quiet crypto-exchange-kafka
check "kafka exporter" systemctl is-active --quiet crypto-exchange-kafka-exporter
check "prometheus" systemctl is-active --quiet crypto-exchange-prometheus
check "grafana" systemctl is-active --quiet crypto-exchange-grafana
check "exchange" systemctl is-active --quiet crypto-exchange
check "NASDAQ replay" systemctl is-active --quiet crypto-exchange-itchreplay
check "NASDAQ observer" systemctl is-active --quiet crypto-exchange-itch-observer
check "replay controller" systemctl is-active --quiet crypto-exchange-replayctl

if [[ -r /etc/crypto-exchange/mysql.env ]]; then
  line="$(cat /etc/crypto-exchange/mysql.env)"
  dsn="${line#EXCHANGE_MYSQL_DSN=\"}"; dsn="${dsn%\"}"
  creds="${dsn#crypto_exchange:}"; password="${creds%%@tcp*}"
  check "mysql application login" mysql --protocol=tcp -h 127.0.0.1 -u crypto_exchange -p"$password" crypto_exchange -NBe 'SELECT 1'
else
  fail "mysql environment is readable by root"
fi

if [[ -r /etc/crypto-exchange/clickhouse.env ]]; then
  set -a
  # shellcheck disable=SC1091
  source /etc/crypto-exchange/clickhouse.env
  set +a
  check "clickhouse application login" clickhouse-client \
    --host "$CLICKHOUSE_HOST" --port "$CLICKHOUSE_TCP_PORT" \
    --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --query 'SELECT 1'
  check "clickhouse market_trades schema" clickhouse-client \
    --host "$CLICKHOUSE_HOST" --port "$CLICKHOUSE_TCP_PORT" \
    --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" \
    --query "EXISTS TABLE crypto_exchange.market_trades"
else
  fail "clickhouse environment is readable by root"
fi

for topic in trade-events trade-events.clickhouse.dlq trade-events.mysql.dlq; do
  check "kafka topic $topic" /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server "$KAFKA_BOOTSTRAP" --describe --topic "$topic"
done

check "kafka exporter metrics" curl -fsS http://127.0.0.1:9308/metrics
check "prometheus ready" curl -fsS "$PROMETHEUS_URL/-/ready"
check "grafana health" curl -fsS "$GRAFANA_URL/api/health"
check "exchange readiness" curl -fsS http://127.0.0.1:39090/readyz
check "replay readiness" curl -fsS http://127.0.0.1:39091/readyz
check "replay controller" curl -fsS http://127.0.0.1:39092/
check "prometheus exchange/replay targets" bash -c   "curl -fsSG '$PROMETHEUS_URL/api/v1/query' --data-urlencode 'query=up{job=~\"crypto-exchange.*\"}' | jq -e '[.data.result[].value[1] | tonumber] | all(. == 1)'"

if [[ -r /etc/crypto-exchange/grafana.env ]]; then
  grafana_user="$(awk -F= '/^GF_SECURITY_ADMIN_USER=/{print $2}' /etc/crypto-exchange/grafana.env)"
  grafana_password="$(awk -F= '/^GF_SECURITY_ADMIN_PASSWORD=/{print $2}' /etc/crypto-exchange/grafana.env)"
  check "grafana prometheus datasource" bash -c \
    "curl -fsS -u '$grafana_user:$grafana_password' '$GRAFANA_URL/api/datasources/uid/prometheus' | jq -e '.uid == \"prometheus\"'"
  check "grafana soak dashboard" bash -c \
    "curl -fsS -u '$grafana_user:$grafana_password' '$GRAFANA_URL/api/dashboards/uid/crypto-exchange-soak' | jq -e '.dashboard.uid == \"crypto-exchange-soak\"'"
else
  fail "grafana environment is readable by root"
fi

check "data root" test -d "$DATA_ROOT"
check "NASDAQ source" test -s "$NASDAQ_SOURCE"
if [[ -s "$NASDAQ_SOURCE" ]]; then
  check "NASDAQ gzip integrity" gzip -t "$NASDAQ_SOURCE"
fi
check "tailscale Mac peer online" bash -c \
  "tailscale status --json | jq -e '.Peer[] | select(.HostName == \"halllomacbook-air\" and .Online == true)'"

if (( failures > 0 )); then
  printf '%d checks failed\n' "$failures" >&2
  exit 1
fi
printf 'all deployment connectivity checks passed\n'
