# 单体向分布式演进：混合控制面与分层数据面

## 1. 核心结论

本项目采用**混合控制面**，而不是纯 K3s 或纯 etcd：

- **K3s 负责基础设施编排与稳定寻址**：`StatefulSet`、`Headless Service`、CoreDNS、Pod 重建、Local PV 和节点调度。
- **独立 etcd 负责业务控制状态**：分片选主、Lease、严格单调 Epoch、权威路由、交易开关和低频市场元数据。
- **数据面只走 Pod 间 TCP/gRPC**：订单、撮合、WAL 复制、成交事件和行情不经过 K3s API 或 etcd。

职责划分的完整设计见 [K3s 与 etcd 控制面职责划分](control/k3s_and_etcd.md)。

## 2. 集群拓扑

三台主机组建 3 节点 K3s 集群，同时运行独立的 3 副本 etcd StatefulSet：

| 主机 | 角色 | 工作负载 |
| --- | --- | --- |
| `mowenhao` | K3s Server + 存储/观测锚点 | etcd、Prometheus、Grafana、MySQL、ClickHouse、Kafka |
| `halllo-max-studio` | K3s Server/Agent | gateway、marketdata、privatedata、matching standby |
| `gpu3` | K3s Server/Agent（撮合节点池） | matching primary 候选、etcd 成员 |

> etcd 是业务控制面，不是 K3s 内部数据库的替代物。K3s 自身的 Kine/SQLite 或内嵌 etcd 与业务 etcd 的数据域完全独立。

## 3. 目标拓扑

```text
K3s Infrastructure Plane
  StatefulSet / Headless Service / CoreDNS / Local PV / Pod lifecycle
                    |
                    | stable pod identity + DNS
                    v
Control etcd Business Plane
  Lease election / Revision Epoch / single leader record / trading switch / Watch
                    |
                    | local atomic snapshot
                    v
Data Plane
  gateway -> matching-core -> WAL replication -> trade events
```

### 3.1 控制面

- `matching-core` 通过 etcd `concurrency.NewSession` + `Election` 竞选每个 shard 的 Leader。
- 获胜节点直接把选举 Key 的 `CreateRevision` 作为 Epoch，并把 `{leader_id, rpc_addr, repl_addr, epoch}` 写成一个 lease-bound Leader 记录。
- Gateway、marketdata、privatedata 持有 etcd `Watch` 驱动的本地不可变快照。
- Matching Core 的单一 Leader 记录同时包含 RPC 与 WAL 复制地址，Standby 直接跟随该权威记录。
- 正常订单路径只读本地快照，零 K8s API / etcd RPC。

### 3.2 数据面

- Gateway 根据本地路由快照，通过 Headless Service DNS 直连 Leader Pod。
- Matching Core 保持单写者串行撮合，并向 Standby 推送带 `(Epoch, SeqIndex)` 的 WAL 流。
- Standby 在本地重放，不对外发布成交事件。
- 成交事件异步进入 Kafka，再落 ClickHouse/MySQL。

## 4. K3s 资源职责

| 资源 | 用途 | 禁止事项 |
| --- | --- | --- |
| `StatefulSet` | 稳定 Pod 名、本地 WAL 卷、有序生命周期 | 不用于推导业务 Leader |
| `Headless Service` | Pod 稳定 DNS 与直接寻址 | 不做交易负载均衡 |
| `ConfigMap` | 仅保存 Headless Service、端口、副本数等静态基础设施描述 | 不保存 Epoch、Leader、动态路由、交易开关 |
| `ServiceAccount` | 统一工作负载身份 | 不授予业务服务 Kubernetes API 权限 |
| `Local PV` | 本地 WAL/快照存储 | 不使用网络存储承载同步 WAL |

## 5. 业务控制面语义

### 5.1 选主与 Fencing

1. 每个 shard 在 etcd 中竞争唯一 election key。
2. 新 Leader 在 etcd `Txn` 内完成 Epoch 递增与路由发布。
3. 请求携带 `ExpectedEpoch`；旧主恢复后因 Epoch 落后被拒绝。
4. Lease 丢失时节点立即摘除就绪状态并停止接单。
5. 任何进程内计数器都不能作为 Epoch 来源。

### 5.2 配置与交易开关

- 交易开关存储在 `/exchange/v1/cluster/flags/trading-mode`。
- market 映射存储在 `/exchange/v1/markets/{symbol}/meta`。
- shard 的 Leader、地址与 Epoch 共用一个 `/exchange/v1/shards/{shardID}/state` 记录。
- 所有变更通过 etcd Watch 推送，并携带 Revision 断点续传。
- Watch compaction 后重新全量加载，不允许静默丢失变更。

### 5.3 K3s 配置边界

`deploy/k3s/configmap.yaml` 只允许类似以下内容：

```json
{
  "shards": {
    "shard-0": {
      "shard_id": "shard-0",
      "headless_service": "matching-hs",
      "namespace": "crypto-exchange",
      "rpc_port": 41001,
      "repl_port": 42001,
      "replicas": 2,
      "pod_prefix": "matching-s0"
    }
  }
}
```

`trading_mode`、`markets`、`lease_name`、`epoch` 和当前 primary 不得写入 ConfigMap。

## 6. 部署形态总表

| 分层 | 模块 | 部署资源 | 控制面 |
| --- | --- | --- | --- |
| 基础设施 | K3s 集群 | Server/Agent | K3s 自身 |
| 业务控制面 | etcd | 3 副本 StatefulSet | 独立 etcd |
| 接入层 | gateway | Deployment | etcd Watch 快照 |
| 撮合核心 | matching-core | StatefulSet + Headless Service | etcd 选主与 Epoch |
| 行情/私有推送 | marketdata / privatedata | Deployment | etcd Watch 快照 |
| 异步消费 | trade-consumers | Deployment | etcd 服务注册 |
| 持久化 | ClickHouse / MySQL / Kafka | 独立部署 | 不进入控制面事务 |

## 7. 故障模型与线性一致性

| 故障 | 期望行为 |
| --- | --- |
| Leader Pod 被杀 | etcd Lease 过期，新 Leader 以更高 Epoch 接管 |
| 旧 Leader 恢复 | 携带旧 Epoch 的写请求被拒绝 |
| Gateway 路由缓存过期 | 发送失败或收到 Epoch mismatch 后等待 Watch 更新 |
| etcd Watch 断线 | 从 Revision 续传；compaction 时全量重载 |
| K3s API 故障 | 已运行数据面不受影响；仅影响 Pod 编排 |
| 节点网络分区 | 旧主失去 Lease 后停写，新主获得更高 Epoch |

单交易对线性一致性必须通过 Porcupine 验证，覆盖并发下单、撤单、Leader 切换和旧 Epoch 恢复。

## 8. 实施阶段

### Phase 1：控制面分层

- 引入 `internal/controlplane/controlplane.go` 作为业务控制面接口。
- 恢复 `internal/controlplane/etcd`：Lease 选主、Revision Epoch、LeaderCache、服务注册。
- 将 `internal/controlplane/k8s` 收敛为基础设施元数据存储，仅负责 CoreDNS 地址解析。

### Phase 2：服务切换

- Gateway、marketdata、privatedata 和 trade-consumers 通过 etcd 读取控制状态并注册服务。
- Matching Core 通过 etcd 选主，移除 K8s Lease 业务选主。
- 删除业务服务对 Kubernetes API 的 RBAC 依赖。

### Phase 3：部署与初始化

- 部署 3 节点 K3s 与独立 3 副本 etcd StatefulSet。
- 使用 `etcd-bootstrap-job.yaml` 初始化交易开关与 market 映射；shard Leader 记录由选主流程创建。
- 验证 `matching-s0-0.matching-hs` 等 CoreDNS 地址互通。

### Phase 4：故障注入与压测

- 强杀 Leader、隔离节点、注入 Toxiproxy 弱网和半开连接。
- 验证零双写、零丢单、无重复成交及 Epoch 单调性。
- 记录切主耗时、p50/p99/p999、etcd Watch 收敛、CPU、RSS、Go heap、GC 暂停和内存碎片指标。
- 所有日志归档到 `docs/testing/`。

## 9. 验收标准

```bash
cd source/backend-final
go test -race ./internal/controlplane/...
go test -race ./internal/distributed/...
```

- 正常订单路径不调用 K3s API 或 etcd。
- K3s ConfigMap 中不存在业务控制字段。
- 旧 Epoch 请求返回 `EPOCH_MISMATCH`。
- etcd Epoch 在多次切主后严格递增。
- Porcupine 检查通过。
- staging 完整集成测试通过后方可合并到 `distributed-migration`，最终进入 `main`。
