#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
PROM_BIN="${PROM_BIN:-/usr/local/bin/prometheus}"
WORK_DIR="${ETCD_PROM_ROOT:-$HOME/.local/share/crypto-exchange/user-prometheus}"
LISTEN_ADDR="${ETCD_PROM_LISTEN:-127.0.0.1:19090}"

mkdir -p "$WORK_DIR/data" "$WORK_DIR/rules"
cp "$ROOT/deploy/monitoring/prometheus/rules/etcd-control-plane.yml" "$WORK_DIR/rules/etcd-control-plane.yml"

cat >"$WORK_DIR/prometheus.yml" <<EOF
global:
  scrape_interval: 10s
  scrape_timeout: 5s
  evaluation_interval: 10s

rule_files:
  - $WORK_DIR/rules/*.yml

scrape_configs:
  - job_name: etcd-control-plane
    metrics_path: /metrics
    scrape_interval: 10s
    static_configs:
      - targets: ['127.0.0.1:23811']
        labels: { cluster: crypto-exchange, service: etcd, plane: control-plane, node: etcd-1 }
      - targets: ['127.0.0.1:23812']
        labels: { cluster: crypto-exchange, service: etcd, plane: control-plane, node: etcd-2 }
      - targets: ['127.0.0.1:23813']
        labels: { cluster: crypto-exchange, service: etcd, plane: control-plane, node: etcd-3 }
      - targets: ['127.0.0.1:23814']
        labels: { cluster: crypto-exchange, service: etcd, plane: control-plane, node: etcd-4 }
      - targets: ['127.0.0.1:23815']
        labels: { cluster: crypto-exchange, service: etcd, plane: control-plane, node: etcd-5 }
EOF

case "${1:-start}" in
  start)
    if [[ -f "$WORK_DIR/prom.pid" ]] && kill -0 "$(cat "$WORK_DIR/prom.pid")" 2>/dev/null; then
      echo "user-space Prometheus already running on http://$LISTEN_ADDR"
      exit 0
    fi
    nohup "$PROM_BIN" \
      --config.file="$WORK_DIR/prometheus.yml" \
      --storage.tsdb.path="$WORK_DIR/data" \
      --storage.tsdb.retention.time=7d \
      --web.listen-address="$LISTEN_ADDR" \
      >"$WORK_DIR/prometheus.log" 2>&1 &
    echo $! >"$WORK_DIR/prom.pid"
    for _ in $(seq 1 30); do
      if curl -fsS "http://${LISTEN_ADDR}/-/ready" >/dev/null 2>&1; then
        echo "user-space Prometheus ready at http://${LISTEN_ADDR}"
        exit 0
      fi
      sleep 0.5
    done
    echo "user-space Prometheus failed to start; see $WORK_DIR/prometheus.log" >&2
    exit 1
    ;;
  stop)
    if [[ -f "$WORK_DIR/prom.pid" ]]; then
      kill -TERM "$(cat "$WORK_DIR/prom.pid")" 2>/dev/null || true
      rm -f "$WORK_DIR/prom.pid"
      echo "stopped user-space Prometheus"
    fi
    ;;
  *)
    echo "Usage: $0 {start|stop}" >&2
    exit 1
    ;;
esac
