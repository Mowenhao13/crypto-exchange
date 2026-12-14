#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
MONITORING_ROOT="/opt/crypto-exchange/monitoring"
DATA_ROOT="/data/crypto-exchange-data"
PROMETHEUS_VERSION="3.2.1"
GRAFANA_VERSION="11.6.0"
KAFKA_EXPORTER_VERSION="1.9.0"

if [[ "$(id -u)" -ne 0 ]]; then
  echo "run as root" >&2
  exit 1
fi

id crypto-exchange >/dev/null 2>&1 || {
  useradd --system --create-home --home-dir "$DATA_ROOT" --shell /usr/sbin/nologin crypto-exchange
}

install -d -m 0755 /usr/local/bin /usr/local/libexec
install -d -m 0755 "$MONITORING_ROOT/prometheus/rules" "$MONITORING_ROOT/grafana/dashboards" \
  "$MONITORING_ROOT/grafana/provisioning/datasources" \
  "$MONITORING_ROOT/grafana/provisioning/dashboards"
install -d -m 0755 /etc/grafana /etc/prometheus/rules
install -d -o root -g root -m 0755 "$DATA_ROOT" "$DATA_ROOT/logs" "$DATA_ROOT/monitoring"
install -d -o crypto-exchange -g crypto-exchange -m 0750 \
  "$DATA_ROOT/monitoring/prometheus" \
  "$DATA_ROOT/grafana" \
  "$DATA_ROOT/grafana/plugins" \
  "$DATA_ROOT/logs/grafana"

install -m 0644 "$ROOT/deploy/monitoring/prometheus/prometheus.yml" "$MONITORING_ROOT/prometheus/prometheus.yml"
install -m 0644 "$ROOT/deploy/monitoring/prometheus/rules/crypto-exchange.yml" "$MONITORING_ROOT/prometheus/rules/crypto-exchange.yml"
install -m 0644 "$ROOT/deploy/monitoring/prometheus/rules/crypto-exchange.yml" /etc/prometheus/rules/crypto-exchange.yml
install -m 0644 "$ROOT/deploy/monitoring/prometheus/rules/etcd-control-plane.yml" "$MONITORING_ROOT/prometheus/rules/etcd-control-plane.yml"
install -m 0644 "$ROOT/deploy/monitoring/prometheus/rules/etcd-control-plane.yml" /etc/prometheus/rules/etcd-control-plane.yml
install -m 0644 "$ROOT/deploy/monitoring/grafana/dashboards/crypto-exchange-soak.json" "$MONITORING_ROOT/grafana/dashboards/crypto-exchange-soak.json"
install -m 0644 "$ROOT/deploy/monitoring/grafana/dashboards/etcd-control-plane.json" "$MONITORING_ROOT/grafana/dashboards/etcd-control-plane.json"
install -m 0644 "$ROOT/deploy/monitoring/grafana/grafana.ini" /etc/grafana/grafana.ini
install -m 0644 "$ROOT/deploy/monitoring/grafana/provisioning/datasources/prometheus.yml" "$MONITORING_ROOT/grafana/provisioning/datasources/prometheus.yml"
install -m 0644 "$ROOT/deploy/monitoring/grafana/provisioning/dashboards/crypto-exchange.yml" "$MONITORING_ROOT/grafana/provisioning/dashboards/crypto-exchange.yml"

if [[ ! -x /usr/local/bin/prometheus ]]; then
  tmp="$(mktemp -d /tmp/prometheus-install.XXXXXX)"
  trap 'find "$tmp" -depth -delete' EXIT
  archive="$tmp/prometheus-${PROMETHEUS_VERSION}.linux-amd64.tar.gz"
  base="https://github.com/prometheus/prometheus/releases/download/v${PROMETHEUS_VERSION}"
  curl -fL --retry 3 --connect-timeout 15 "$base/prometheus-${PROMETHEUS_VERSION}.linux-amd64.tar.gz" -o "$archive"
  curl -fsSL --retry 3 --connect-timeout 15 "$base/sha256sums.txt" -o "$tmp/sha256sums.txt"
  (cd "$tmp" && grep "prometheus-${PROMETHEUS_VERSION}.linux-amd64.tar.gz" sha256sums.txt | sha256sum -c -)
  tar -C "$tmp" -xzf "$archive"
  install -m 0755 "$tmp/prometheus-${PROMETHEUS_VERSION}.linux-amd64/prometheus" /usr/local/bin/prometheus
  install -m 0755 "$tmp/prometheus-${PROMETHEUS_VERSION}.linux-amd64/promtool" /usr/local/bin/promtool
fi

if [[ ! -x /usr/local/bin/kafka_exporter ]]; then
  GOBIN=/usr/local/bin /usr/local/go/bin/go install "github.com/danielqsj/kafka_exporter@v${KAFKA_EXPORTER_VERSION}"
  chmod 0755 /usr/local/bin/kafka_exporter
fi

if ! dpkg-query -W -f='${Status}' "grafana" 2>/dev/null | grep -q 'install ok installed'; then
  install -d -m 0755 /etc/apt/keyrings
  curl -fsSL --retry 3 --connect-timeout 15 https://packages.grafana.com/gpg.key |
    gpg --dearmor --yes -o /etc/apt/keyrings/grafana.gpg
  chmod 0644 /etc/apt/keyrings/grafana.gpg
  printf '%s\n' \
    'deb [signed-by=/etc/apt/keyrings/grafana.gpg] https://apt.grafana.com stable main' \
    >/etc/apt/sources.list.d/grafana.list
  DEBIAN_FRONTEND=noninteractive apt-get update -qq
  DEBIAN_FRONTEND=noninteractive apt-get install -y -qq "grafana=${GRAFANA_VERSION}"
fi

systemctl disable --now grafana-server.service 2>/dev/null || true

if [[ ! -f /etc/crypto-exchange/grafana.env ]]; then
  install -d -o root -g crypto-exchange -m 0750 /etc/crypto-exchange
  install -o root -g crypto-exchange -m 0640 /dev/null /etc/crypto-exchange/grafana.env
  {
    printf 'GF_SECURITY_ADMIN_USER=admin\n'
    printf 'GF_SECURITY_ADMIN_PASSWORD=%s\n' "$(openssl rand -hex 24)"
    printf 'GF_AUTH_ANONYMOUS_ENABLED=false\n'
    printf 'GF_ANALYTICS_REPORTING_ENABLED=false\n'
    printf 'GF_ANALYTICS_CHECK_FOR_UPDATES=false\n'
    printf 'GF_ANALYTICS_CHECK_FOR_PLUGIN_UPDATES=false\n'
    printf 'GF_NEWS_NEWS_FEED_ENABLED=false\n'
  } >/etc/crypto-exchange/grafana.env
fi

install -m 0644 "$ROOT/deploy/systemd/crypto-exchange-kafka-exporter.service" /etc/systemd/system/crypto-exchange-kafka-exporter.service
install -m 0644 "$ROOT/deploy/systemd/crypto-exchange-prometheus.service" /etc/systemd/system/crypto-exchange-prometheus.service
install -m 0644 "$ROOT/deploy/systemd/crypto-exchange-grafana.service" /etc/systemd/system/crypto-exchange-grafana.service

/usr/local/bin/promtool check config "$MONITORING_ROOT/prometheus/prometheus.yml"
systemctl daemon-reload
systemctl enable --now crypto-exchange-kafka-exporter.service
systemctl enable --now crypto-exchange-prometheus.service
systemctl enable --now crypto-exchange-grafana.service
systemctl restart crypto-exchange-kafka-exporter.service crypto-exchange-prometheus.service crypto-exchange-grafana.service

for _ in $(seq 1 60); do
  if curl -fsS --max-time 2 http://127.0.0.1:9090/-/ready >/dev/null &&
     curl -fsS --max-time 2 http://100.110.246.22:3001/api/health >/dev/null; then
    echo "native monitoring stack is ready"
    exit 0
  fi
  sleep 1
done

journalctl -u crypto-exchange-kafka-exporter.service -u crypto-exchange-prometheus.service -u crypto-exchange-grafana.service -n 120 --no-pager >&2 || true
exit 1
