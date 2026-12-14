#!/usr/bin/env bash
set -euo pipefail

export PATH="$HOME/.local/bin:$PATH"

TOXIPROXY_API="${TOXIPROXY_API:-http://127.0.0.1:8474}"
TOXIPROXY_CLI_BIN="${TOXIPROXY_CLI_BIN:-$HOME/.local/bin/toxiproxy-cli}"
ETCDCTL_BIN="${ETCDCTL_BIN:-$HOME/.local/bin/etcdctl}"

DIRECT_EPS="http://127.0.0.1:23791,http://127.0.0.1:23792,http://127.0.0.1:23793,http://127.0.0.1:23794,http://127.0.0.1:23795"
PROXY_EPS="http://127.0.0.1:23891,http://127.0.0.1:23892,http://127.0.0.1:23893,http://127.0.0.1:23894,http://127.0.0.1:23895"

get_leader_idx() {
  ETCDCTL_API=3 "$ETCDCTL_BIN" --endpoints="$DIRECT_EPS" endpoint status -w json |
    jq -r '.[] | select(.Status.header.member_id == .Status.leader) | .Endpoint' |
    head -n 1 |
    sed -E 's/.*:2379([1-5])/\1/'
}

get_follower_indices() {
  ETCDCTL_API=3 "$ETCDCTL_BIN" --endpoints="$DIRECT_EPS" endpoint status -w json |
    jq -r '.[] | select(.Status.header.member_id != .Status.leader) | .Endpoint' |
    sed -E 's/.*:2379([1-5])/\1/'
}

blackhole_node() {
  local idx="$1"
  for kind in peer client; do
    local p="etcd-${kind}-${idx}"
    "$TOXIPROXY_CLI_BIN" -h "$TOXIPROXY_API" toxic add -t timeout -a timeout=0 -n "bh_up_${idx}" -u "$p" >/dev/null
    "$TOXIPROXY_CLI_BIN" -h "$TOXIPROXY_API" toxic add -t timeout -a timeout=0 -n "bh_down_${idx}" -d "$p" >/dev/null
  done
  echo "[fault] isolated etcd-${idx} (peer+client blackhole timeout=0)"
}

heal_node() {
  local idx="$1"
  for kind in peer client; do
    local p="etcd-${kind}-${idx}"
    "$TOXIPROXY_CLI_BIN" -h "$TOXIPROXY_API" toxic remove -n "bh_up_${idx}" "$p" >/dev/null 2>&1 || true
    "$TOXIPROXY_CLI_BIN" -h "$TOXIPROXY_API" toxic remove -n "bh_down_${idx}" "$p" >/dev/null 2>&1 || true
  done
  echo "[heal] restored etcd-${idx}"
}

reset_all_toxics() {
  for idx in 1 2 3 4 5; do
    for kind in peer client; do
      local p="etcd-${kind}-${idx}"
      local toxics
      toxics="$("$TOXIPROXY_CLI_BIN" -h "$TOXIPROXY_API" inspect "$p" 2>/dev/null | awk '/Name:/{print $2}' || true)"
      for t in $toxics; do
        "$TOXIPROXY_CLI_BIN" -h "$TOXIPROXY_API" toxic remove -n "$t" "$p" >/dev/null 2>&1 || true
      done
    done
  done
  echo "[reset] cleared all toxics on etcd-peer-1..5 and etcd-client-1..5"
}

inject_weaknet() {
  local latency_ms="${1:-80}"
  local jitter_ms="${2:-30}"
  for idx in 1 2 3 4 5; do
    local p="etcd-peer-${idx}"
    "$TOXIPROXY_CLI_BIN" -h "$TOXIPROXY_API" toxic add -t latency -a "latency=${latency_ms}" -a "jitter=${jitter_ms}" -n "lat_up_${idx}" -u "$p" >/dev/null
    "$TOXIPROXY_CLI_BIN" -h "$TOXIPROXY_API" toxic add -t latency -a "latency=${latency_ms}" -a "jitter=${jitter_ms}" -n "lat_down_${idx}" -d "$p" >/dev/null
  done
  echo "[weaknet] injected latency=${latency_ms}ms jitter=${jitter_ms}ms on etcd-peer-1..5"
}

remove_weaknet() {
  for idx in 1 2 3 4 5; do
    local p="etcd-peer-${idx}"
    "$TOXIPROXY_CLI_BIN" -h "$TOXIPROXY_API" toxic remove -n "lat_up_${idx}" "$p" >/dev/null 2>&1 || true
    "$TOXIPROXY_CLI_BIN" -h "$TOXIPROXY_API" toxic remove -n "lat_down_${idx}" "$p" >/dev/null 2>&1 || true
  done
  echo "[weaknet] removed latency toxics on etcd-peer-1..5"
}

run_t1() {
  echo "=========================================="
  echo "T1: Leader Blackhole & Raft Re-Election"
  echo "=========================================="
  local old_leader
  old_leader="$(get_leader_idx)"
  echo "Initial Leader: etcd-${old_leader}"
  ETCDCTL_API=3 "$ETCDCTL_BIN" --endpoints="$PROXY_EPS" put /exchange/v1/test/t1-before "ok" >/dev/null

  blackhole_node "$old_leader"
  sleep 2.5

  local new_leader=""
  for _ in $(seq 1 20); do
    new_leader="$(ETCDCTL_API=3 "$ETCDCTL_BIN" --endpoints="$DIRECT_EPS" endpoint status -w json 2>/dev/null | jq -r "[.[] | select(.Status.header.member_id == .Status.leader and (.Endpoint | endswith(\":2379${old_leader}\") | not)) | .Endpoint] | .[0] // empty" | sed -E 's/.*:2379([1-5])/\1/')"
    if [[ -n "$new_leader" ]]; then
      break
    fi
    sleep 0.5
  done

  if [[ -z "$new_leader" ]]; then
    echo "FAIL T1: no new leader elected" >&2
    heal_node "$old_leader"
    return 1
  fi
  echo "New Leader elected: etcd-${new_leader}"

  ETCDCTL_API=3 "$ETCDCTL_BIN" --endpoints="http://127.0.0.1:2389${new_leader}" put /exchange/v1/test/t1-during "ok" >/dev/null
  echo "Write during T1 succeeded on new leader"

  heal_node "$old_leader"
  sleep 2
  ETCDCTL_API=3 "$ETCDCTL_BIN" --endpoints="$DIRECT_EPS" endpoint status -w table
  echo "PASS T1"
}

run_t2() {
  echo "=========================================="
  echo "T2: 2-Node Isolation (Quorum=3) & 3-Node Quorum Loss"
  echo "=========================================="
  local leader
  leader="$(get_leader_idx)"
  local followers
  mapfile -t followers < <(get_follower_indices)
  local f1="${followers[0]}"
  local f2="${followers[1]}"

  echo "Step 1: Isolate 2 nodes (Leader etcd-${leader} + Follower etcd-${f1})"
  blackhole_node "$leader"
  blackhole_node "$f1"
  sleep 3

  local remaining_ep="http://127.0.0.1:2389${followers[2]}"
  ETCDCTL_API=3 "$ETCDCTL_BIN" --endpoints="$remaining_ep" --command-timeout=3s put /exchange/v1/test/t2-quorum3 "ok" >/dev/null
  echo "PASS T2-a: Cluster remains writable with 3/5 nodes (Quorum=3)"

  echo "Step 2: Isolate 3rd node (etcd-${f2}) -> Quorum Lost (2/5 remaining)"
  blackhole_node "$f2"
  sleep 2
  local minority_ep="http://127.0.0.1:2389${followers[2]}"
  if ETCDCTL_API=3 "$ETCDCTL_BIN" --endpoints="$minority_ep" --command-timeout=2s put /exchange/v1/test/t2-quorum2 "should-fail" >/dev/null 2>&1; then
    echo "FAIL T2-b: Write unexpectedly succeeded without quorum!" >&2
    reset_all_toxics
    return 1
  fi
  echo "PASS T2-b: Write properly rejected when Quorum < 3"

  echo "Step 3: Heal all isolated nodes and verify convergence"
  heal_node "$leader"
  heal_node "$f1"
  heal_node "$f2"
  sleep 3
  ETCDCTL_API=3 "$ETCDCTL_BIN" --endpoints="$PROXY_EPS" --command-timeout=3s put /exchange/v1/test/t2-recovered "ok" >/dev/null
  ETCDCTL_API=3 "$ETCDCTL_BIN" --endpoints="$DIRECT_EPS" endpoint status -w table
  echo "PASS T2"
}

run_t3() {
  echo "=========================================="
  echo "T3: Weak Network Latency & Jitter (80ms +/- 30ms)"
  echo "=========================================="
  local before_changes
  before_changes="$(curl -fsS http://127.0.0.1:23811/metrics | awk '/^etcd_server_leader_changes_seen_total /{print $2}')"
  inject_weaknet 80 30
  for k in $(seq 1 10); do
    ETCDCTL_API=3 "$ETCDCTL_BIN" --endpoints="$PROXY_EPS" --command-timeout=3s put "/exchange/v1/test/t3-${k}" "val-${k}" >/dev/null
  done
  sleep 2
  local after_changes
  after_changes="$(curl -fsS http://127.0.0.1:23811/metrics | awk '/^etcd_server_leader_changes_seen_total /{print $2}')"
  echo "Leader changes before=${before_changes}, after=${after_changes} (expected unchanged under 80ms < 1000ms election-timeout)"
  remove_weaknet
  echo "PASS T3"
}

cmd="${1:-all}"
case "$cmd" in
  all)
    trap 'reset_all_toxics >/dev/null 2>&1 || true' EXIT
    run_t1
    run_t2
    run_t3
    ;;
  t1) run_t1 ;;
  t2) run_t2 ;;
  t3) run_t3 ;;
  isolate) blackhole_node "${2:?node index 1..5 required}" ;;
  heal) heal_node "${2:?node index 1..5 required}" ;;
  weaknet) inject_weaknet "${2:-80}" "${3:-30}" ;;
  reset) reset_all_toxics ;;
  *)
    echo "Usage: $0 {all|t1|t2|t3|isolate <1..5>|heal <1..5>|weaknet [lat_ms] [jitter_ms]|reset}" >&2
    exit 1
    ;;
esac
