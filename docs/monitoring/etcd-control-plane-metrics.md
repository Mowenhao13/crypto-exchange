# etcd Control Plane Dashboard 逐项指标说明

本文说明 [deploy/monitoring/grafana/dashboards/etcd-control-plane.json](../../deploy/monitoring/grafana/dashboards/etcd-control-plane.json) 监控面板（UID：`etcd-control-plane`）的每个 Panel、PromQL 表达式、健康阈值与故障排查要点。

架构约束见：[docs/architecture/distributed/containerization-and-k8s-roadmap.md](../architecture/distributed/containerization-and-k8s-roadmap.md)。

## 抓取与角色约定

- Prometheus Job：`etcd-control-plane`（每 `10s` 抓取一次）
- 5 节点独立 Metrics 端点：`127.0.0.1:23811` (`etcd-1`) 至 `127.0.0.1:23815` (`etcd-5`)
- 架构红线：**etcd 严格限定在 Control Plane**，仅承载分片选主/租约/Epoch、成员发现、路由表与控制面开关。

---

## Row 1：集群选主与成员健康（Leader Election & Member Health）

| Panel ID | 标题 | 核心 PromQL | 健康阈值与排查 |
| :---: | :--- | :--- | :--- |
| 1 | Members Up (Quorum >= 3) | `sum(up{job="etcd-control-plane"}) or vector(0)` | `5` 正常；`3–4` 冗余降级；`< 3` 丧失 Quorum（Critical） |
| 2 | Cluster Has Leader | `min(etcd_server_has_leader{job="etcd-control-plane"}) or vector(0)` | 必须为 `1 (HAS LEADER)`；`0` 表示无主或分区 |
| 3 | Active Leader Count | `sum(etcd_server_is_leader{job="etcd-control-plane"}) or vector(0)` | 稳态必须为 `1`；`0` 为无主，持续 `>= 2` 需排查分区/采集延迟 |
| 4 | Member Health (UP / DOWN) | `up{job="etcd-control-plane"}` | 逐节点展示 `etcd-1..etcd-5` 存活状态 |
| 5 | Leader Changes (15m) | `max(increase(etcd_server_leader_changes_seen_total{job="etcd-control-plane"}[15m])) or vector(0)` | 稳态应为 `0`；`>= 3` 触发 Warning，优先检查 `fsync` 延迟与 CPU 争抢 |
| 6 | Leader Election Timeline & Changes (5m) | `etcd_server_is_leader` / `increase(etcd_server_leader_changes_seen_total[5m])` | 定位具体哪一节点成为 Leader 以及切主时间点 |
| 7 | Peer Network RTT (p99) & Send Failures | `etcd_network_peer_round_trip_time_seconds_bucket` / `rate(etcd_network_peer_sent_failures_total[5m])` | 单机回环正常应 `< 5ms` 且 `failures/s == 0`；注入 `SIGSTOP` 分区时可明显观测到失败尖刺 |

---

## Row 2：磁盘落盘延迟（Disk Fsync Latency）

| Panel ID | 标题 | 核心 PromQL | 健康阈值与排查 |
| :---: | :--- | :--- | :--- |
| 8 | Cluster Max WAL Fsync p99 | `max(histogram_quantile(0.99, sum by (le, instance) (rate(etcd_disk_wal_fsync_duration_seconds_bucket{job="etcd-control-plane"}[5m]))))` | 健康 `< 10ms`；Warning `> 25ms`；Critical `> 100ms` |
| 9 | Cluster Max Backend Commit p99 | `max(histogram_quantile(0.99, sum by (le, instance) (rate(etcd_disk_backend_commit_duration_seconds_bucket{job="etcd-control-plane"}[5m]))))` | 健康 `< 25ms`；Warning `> 50ms`；Critical `> 250ms` |
| 10 | WAL Write Throughput (Bytes/s) | `rate(etcd_disk_wal_write_bytes_total[5m])` | 控制面稳态应保持极低写入速率；持续飙升说明有数据面写入误入 etcd |
| 11 | WAL Fsync Duration by Member (p50 / p95 / p99) | `etcd_disk_wal_fsync_duration_seconds_bucket` | 定位单个 etcd 节点或整机磁盘队列是否与撮合 WAL 冲突 |
| 12 | Backend BoltDB Commit Duration (p50 / p99) | `etcd_disk_backend_commit_duration_seconds_bucket` | 检查 BoltDB 落盘抖动、压缩或 DB 碎片影响 |

---

## Row 3：Raft 共识与提案状态（Raft Consensus & Proposal Status）

| Panel ID | 标题 | 核心 PromQL | 健康阈值与排查 |
| :---: | :--- | :--- | :--- |
| 13 | Pending Proposals (Max) | `max(etcd_server_proposals_pending) or vector(0)` | 稳态应接近 `0`；持续 `> 5` Warning、`> 20` Critical |
| 14 | Failed Proposals (5m) | `sum(increase(etcd_server_proposals_failed_total[5m])) or vector(0)` | 稳态必须为 `0`；出现 `> 0` 说明发生切主超时、Quorum 异常或磁盘卡顿 |
| 15 | Max Apply Lag (Committed - Applied) | `max(etcd_server_proposals_committed_total - etcd_server_proposals_applied_total) or vector(0)` | 应接近 `0`；持续 `> 100` 说明状态机 apply 积压 |
| 16 | Proposal Commit Rate | `max(rate(etcd_server_proposals_committed_total[5m])) or vector(0)` | 控制面低频写入速率基线（常规 `< 200 ops`） |
| 17 | Raft Proposals Committed & Applied Rate | `rate(etcd_server_proposals_committed_total[5m])` & `applied_total` | 正常情况下 `committed/s` 与 `applied/s` 两条曲线重合 |
| 18 | Raft Pending, Failed, Apply Lag & Slow Ops | `proposals_pending` / `proposals_failed_total` / `apply_lag` / `slow_apply_total` / `slow_read_indexes_total` | 综合定位 Raft 共识瓶颈与慢线性读 |

---

## Row 4：存储容量与 DB 大小（Storage Capacity & DB Size）

| Panel ID | 标题 | 核心 PromQL | 健康阈值与排查 |
| :---: | :--- | :--- | :--- |
| 19 | Max DB Quota Usage | `max(etcd_mvcc_db_total_size_in_bytes / etcd_server_quota_backend_bytes)` | `< 70%` 正常；`> 70%` Warning；`> 85%` Critical（100% 触发 `NOSPACE` 禁写） |
| 20 | Max Physical DB Size | `max(etcd_mvcc_db_total_size_in_bytes)` | 物理 BoltDB 文件大小（计入配额） |
| 21 | Max In-Use DB Size | `max(etcd_mvcc_db_total_size_in_use_in_bytes)` | 有效数据体积；若远小于物理大小说明碎片高 |
| 22 | Backend Quota Limit | `min(etcd_server_quota_backend_bytes)` | 默认规划为 `2 GiB`（`--quota-backend-bytes=2147483648`） |
| 23 | DB Physical Size vs In-Use Size vs Quota | `total_size` / `in_use_size` / `quota_limit` | 跟踪 DB 增长趋势与自动 compaction 效果 |
| 24 | DB Quota Utilization & Fragmentation Ratio | `quota_usage` & `(total - in_use) / total` | 碎片率持续 `> 40%` 时逐节点滚动执行 `etcdctl defrag` |

---

## Row 5：控制面边界守护与单机资源占用（Control-Plane Guardrails & Footprint）

| Panel ID | 标题 | 核心 PromQL | 健康阈值与排查 |
| :---: | :--- | :--- | :--- |
| 25 | Control-Plane Key Count & Active Watchers | `etcd_debugging_mvcc_keys_total` / `etcd_debugging_mvcc_watcher_total` | 稳态 Key 数应 `< 10,000`；异常暴涨说明违反了“etcd 仅限控制面”红线 |
| 26 | Control-Plane KV Operations Rate | `rate(etcd_mvcc_{put,delete,range}_total[5m])` | 核验数据面未在下单热路径同步读写 etcd |
| 27 | etcd Memory RSS & Go Heap | `process_resident_memory_bytes` / `go_memstats_alloc_bytes` | 记录单机 5 节点模拟时的内存开销 |
| 28 | etcd CPU Cores, Goroutines & Open FDs | `rate(process_cpu_seconds_total[5m])` / `go_goroutines` / `process_open_fds` | 确认 5 节点 etcd 未挤占 `matching-core` 的 CPU 核与 FD 配额 |

---

## Toxiproxy 弱网与网络分区演练观测要点

弱网与分区测试期间，etcd Peer/Client 流量经由 Toxiproxy 代理端口（`23901..23905`、`23891..23895`），而 **Prometheus 始终直连 `23811..23815` 抓取 `/metrics`**，确保故障注入期间监控曲线不中断：

- **Leader 网络黑洞（Toxiproxy `timeout` toxic）**：重点观察 Panel 2（Cluster Has Leader 短暂波动后恢复为 1）、Panel 3（Active Leader Count 回归 1）、Panel 5/6（Leader Changes +1 及新 Leader 切换时间线）、Panel 7（被隔离节点 Peer Send Failures 飙升）以及 Panel 14（旧主在退位前的 Failed Proposals）。
- **弱网延迟与抖动（`latency` + `jitter` + `bandwidth` / `slicer`）**：重点观察 Panel 7（Peer Network RTT p99 抬升曲线）、Panel 13（Pending Proposals 是否积压）以及 Panel 5（是否因超过 `election-timeout` 触发误选主）。
- **双节点隔离 / 失 Quorum 验证**：观察 Panel 1（Members Up 降至 3 保持可写，降至 2 触发 `EtcdClusterQuorumLost`）与 Panel 14（Failed Proposals），解除 toxic 后确认全部指标自动回落至稳态基线。

---

## 导入与校验

### 1. 校验仓库 JSON、Prometheus 配置与告警规则（无需 sudo）

```bash
jq -e . deploy/monitoring/grafana/dashboards/etcd-control-plane.json >/dev/null
promtool check rules deploy/monitoring/prometheus/rules/etcd-control-plane.yml
```

### 2. 无 sudo 环境导入 Grafana 面板

1. 打开 Grafana（如 `http://mowenhao.tailb3fb0f.ts.net:3001`）-> **Dashboards -> New -> Import**；
2. 点击 **Upload dashboard JSON file**，上传 `deploy/monitoring/grafana/dashboards/etcd-control-plane.json`；
3. 选择 Prometheus 数据源（UID: `prometheus`）并导入。

> 若具备管理员权限同步系统级监控栈，直接执行 `sudo bash deploy/monitoring/install-native.sh`，该脚本会自动将 `etcd-control-plane.json`、`prometheus.yml` 与 `rules/etcd-control-plane.yml` 同步至 `/opt/crypto-exchange/monitoring/`。
