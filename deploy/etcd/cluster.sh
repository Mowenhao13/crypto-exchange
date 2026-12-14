#!/usr/bin/env bash
set -euo pipefail

export PATH="$HOME/.local/bin:$PATH"

ETCD_CLUSTER_ROOT="${ETCD_CLUSTER_ROOT:-$HOME/.local/share/crypto-exchange/etcd-cluster}"
ETCD_BIN="${ETCD_BIN:-$HOME/.local/bin/etcd}"
ETCDCTL_BIN="${ETCDCTL_BIN:-$HOME/.local/bin/etcdctl}"
TOXIPROXY_SERVER_BIN="${TOXIPROXY_SERVER_BIN:-$HOME/.local/bin/toxiproxy-server}"
TOXIPROXY_CLI_BIN="${TOXIPROXY_CLI_BIN:-$HOME/.local/bin/toxiproxy-cli}"
TOXIPROXY_API="${TOXIPROXY_API:-http://127.0.0.1:8474}"
ETCD_USE_TOXIPROXY="${ETCD_USE_TOXIPROXY:-true}"
ETCD_CLUSTER_TOKEN="${ETCD_CLUSTER_TOKEN:-crypto-exchange-cp-v1}"

LOG_DIR="$ETCD_CLUSTER_ROOT/logs"
PID_DIR="$ETCD_CLUSTER_ROOT/pids"
SNAP_DIR="$ETCD_CLUSTER_ROOT/snapshots"

NODES=(1 2 3 4 5)

require_bins() {
  for b in "$ETCD_BIN" "$ETCDCTL_BIN"; do
    if [[ ! -x "$b" ]]; then
      echo "missing binary: $b" >&2
      exit 1
    fi
  done
  if [[ "$ETCD_USE_TOXIPROXY" == "true" ]]; then
    for b in "$TOXIPROXY_SERVER_BIN" "$TOXIPROXY_CLI_BIN"; do
      if [[ ! -x "$b" ]]; then
        echo "missing binary: $b" >&2
        exit 1
      fi
    done
  fi
}

is_pid_running() {
  local pid_file="$1"
  [[ -f "$pid_file" ]] || return 1
  local pid
  pid="$(cat "$pid_file" 2>/dev/null || true)"
  [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null
}

start_toxiproxy() {
  mkdir -p "$LOG_DIR" "$PID_DIR"
  if is_pid_running "$PID_DIR/toxiproxy.pid"; then
    echo "toxiproxy-server already running (pid $(cat "$PID_DIR/toxiproxy.pid"))"
  else
    nohup "$TOXIPROXY_SERVER_BIN" -host 127.0.0.1 -port 8474 \
      >"$LOG_DIR/toxiproxy.log" 2>&1 &
    echo $! >"$PID_DIR/toxiproxy.pid"
    for _ in $(seq 1 30); do
      if curl -fsS "$TOXIPROXY_API/version" >/dev/null 2>&1; then
        break
      fi
      sleep 0.2
    done
    if ! curl -fsS "$TOXIPROXY_API/version" >/dev/null 2>&1; then
      echo "toxiproxy-server failed to start; see $LOG_DIR/toxiproxy.log" >&2
      exit 1
    fi
    echo "toxiproxy-server started on $TOXIPROXY_API"
  fi

  local existing
  existing="$("$TOXIPROXY_CLI_BIN" -h "$TOXIPROXY_API" list 2>/dev/null || true)"
  for i in "${NODES[@]}"; do
    local p_name="etcd-peer-${i}"
    local c_name="etcd-client-${i}"
    if ! grep -qw "$p_name" <<<"$existing"; then
      "$TOXIPROXY_CLI_BIN" -h "$TOXIPROXY_API" create \
        -l "127.0.0.1:$((23900 + i))" \
        -u "127.0.0.1:$((23800 + i))" \
        "$p_name" >/dev/null
    fi
    if ! grep -qw "$c_name" <<<"$existing"; then
      "$TOXIPROXY_CLI_BIN" -h "$TOXIPROXY_API" create \
        -l "127.0.0.1:$((23890 + i))" \
        -u "127.0.0.1:$((23790 + i))" \
        "$c_name" >/dev/null
    fi
  done
  echo "toxiproxy proxies ready (peer: 23901..23905, client: 23891..23895)"
}

initial_cluster_arg() {
  local parts=()
  for i in "${NODES[@]}"; do
    local pport=$((23800 + i))
    if [[ "$ETCD_USE_TOXIPROXY" == "true" ]]; then
      pport=$((23900 + i))
    fi
    parts+=("etcd-${i}=http://127.0.0.1:${pport}")
  done
  local IFS=,
  echo "${parts[*]}"
}

endpoints_arg() {
  local parts=()
  for i in "${NODES[@]}"; do
    local cport=$((23790 + i))
    if [[ "$ETCD_USE_TOXIPROXY" == "true" ]]; then
      cport=$((23890 + i))
    fi
    parts+=("http://127.0.0.1:${cport}")
  done
  local IFS=,
  echo "${parts[*]}"
}

direct_endpoints_arg() {
  local parts=()
  for i in "${NODES[@]}"; do
    parts+=("http://127.0.0.1:$((23790 + i))")
  done
  local IFS=,
  echo "${parts[*]}"
}

start_etcd() {
  mkdir -p "$ETCD_CLUSTER_ROOT" "$LOG_DIR" "$PID_DIR" "$SNAP_DIR"
  local cluster_str
  cluster_str="$(initial_cluster_arg)"

  for i in "${NODES[@]}"; do
    local name="etcd-${i}"
    local pid_file="$PID_DIR/${name}.pid"
    if is_pid_running "$pid_file"; then
      echo "$name already running (pid $(cat "$pid_file"))"
      continue
    fi

    local c_listen=$((23790 + i))
    local p_listen=$((23800 + i))
    local m_listen=$((23810 + i))
    local c_adv=$c_listen
    local p_adv=$p_listen
    if [[ "$ETCD_USE_TOXIPROXY" == "true" ]]; then
      c_adv=$((23890 + i))
      p_adv=$((23900 + i))
    fi

    mkdir -p "$ETCD_CLUSTER_ROOT/$name"
    nohup "$ETCD_BIN" \
      --name="$name" \
      --data-dir="$ETCD_CLUSTER_ROOT/$name" \
      --listen-client-urls="http://127.0.0.1:${c_listen}" \
      --advertise-client-urls="http://127.0.0.1:${c_adv}" \
      --listen-peer-urls="http://127.0.0.1:${p_listen}" \
      --initial-advertise-peer-urls="http://127.0.0.1:${p_adv}" \
      --listen-metrics-urls="http://127.0.0.1:${m_listen}" \
      --initial-cluster="$cluster_str" \
      --initial-cluster-token="$ETCD_CLUSTER_TOKEN" \
      --initial-cluster-state=new \
      --quota-backend-bytes=2147483648 \
      --auto-compaction-mode=periodic \
      --auto-compaction-retention=1h \
      --snapshot-count=10000 \
      --heartbeat-interval=100 \
      --election-timeout=1000 \
      >"$LOG_DIR/${name}.log" 2>&1 &
    echo $! >"$pid_file"
    echo "started $name (pid $(cat "$pid_file"), client :${c_listen}, peer :${p_listen}, metrics :${m_listen})"
  done

  echo "waiting for 5-node etcd cluster health..."
  local eps
  eps="$(direct_endpoints_arg)"
  for _ in $(seq 1 60); do
    if ETCDCTL_API=3 "$ETCDCTL_BIN" --endpoints="$eps" endpoint health >/dev/null 2>&1; then
      echo "5-node etcd cluster is healthy!"
      return 0
    fi
    sleep 0.5
  done
  echo "cluster did not become healthy in time; check $LOG_DIR" >&2
  return 1
}

stop_all() {
  for i in "${NODES[@]}"; do
    local name="etcd-${i}"
    local pid_file="$PID_DIR/${name}.pid"
    if is_pid_running "$pid_file"; then
      local pid
      pid="$(cat "$pid_file")"
      kill -TERM "$pid" 2>/dev/null || true
      for _ in $(seq 1 20); do
        kill -0 "$pid" 2>/dev/null || break
        sleep 0.2
      done
      kill -KILL "$pid" 2>/dev/null || true
      echo "stopped $name (pid $pid)"
    fi
    rm -f "$pid_file"
  done

  if is_pid_running "$PID_DIR/toxiproxy.pid"; then
    local tpid
    tpid="$(cat "$PID_DIR/toxiproxy.pid")"
    kill -TERM "$tpid" 2>/dev/null || true
    rm -f "$PID_DIR/toxiproxy.pid"
    echo "stopped toxiproxy-server (pid $tpid)"
  fi
}

status_all() {
  local eps
  eps="$(direct_endpoints_arg)"
  echo "=== Endpoint Status (direct) ==="
  ETCDCTL_API=3 "$ETCDCTL_BIN" --endpoints="$eps" endpoint status -w table
  echo ""
  echo "=== Member List ==="
  ETCDCTL_API=3 "$ETCDCTL_BIN" --endpoints="$eps" member list -w table
  if [[ "$ETCD_USE_TOXIPROXY" == "true" ]] && curl -fsS "$TOXIPROXY_API/version" >/dev/null 2>&1; then
    echo ""
    echo "=== Toxiproxy Proxies ==="
    "$TOXIPROXY_CLI_BIN" -h "$TOXIPROXY_API" list
  fi
}

health_all() {
  local eps
  eps="$(direct_endpoints_arg)"
  ETCDCTL_API=3 "$ETCDCTL_BIN" --endpoints="$eps" endpoint health -w table
}

take_snapshot() {
  mkdir -p "$SNAP_DIR"
  local ts
  ts="$(date -u +%Y%m%dT%H%M%SZ)"
  local out="$SNAP_DIR/etcd-snapshot-${ts}.db"
  ETCDCTL_API=3 "$ETCDCTL_BIN" --endpoints="http://127.0.0.1:23791" snapshot save "$out"
  ETCDCTL_API=3 "$ETCDCTL_BIN" snapshot status "$out" -w table
}

cmd="${1:-}"
case "$cmd" in
  start)
    require_bins
    if [[ "$ETCD_USE_TOXIPROXY" == "true" ]]; then
      start_toxiproxy
    fi
    start_etcd
    status_all
    ;;
  stop)
    stop_all
    ;;
  restart)
    stop_all
    require_bins
    if [[ "$ETCD_USE_TOXIPROXY" == "true" ]]; then
      start_toxiproxy
    fi
    start_etcd
    status_all
    ;;
  status)
    status_all
    ;;
  health)
    health_all
    ;;
  snapshot)
    take_snapshot
    ;;
  clean)
    stop_all
    if [[ "${2:-}" != "--yes" ]]; then
      echo "Pass --yes to delete $ETCD_CLUSTER_ROOT" >&2
      exit 1
    fi
    rm -rf "$ETCD_CLUSTER_ROOT"
    echo "removed $ETCD_CLUSTER_ROOT"
    ;;
  run)
    require_bins
    trap 'stop_all; exit 0' INT TERM
    if [[ "$ETCD_USE_TOXIPROXY" == "true" ]]; then
      start_toxiproxy
    fi
    start_etcd
    status_all
    echo "5-node etcd + toxiproxy running in foreground daemon mode..."
    while true; do
      sleep 15
    done
    ;;
  *)
    echo "Usage: $0 {start|stop|restart|status|health|snapshot|run|clean --yes}" >&2
    exit 1
    ;;
esac
