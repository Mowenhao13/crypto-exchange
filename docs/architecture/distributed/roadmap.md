# 分布式演进路线

控制面职责划分、数据模型与验收细节以
[K3s 与 etcd 控制面职责划分](control/k3s_and_etcd.md) 为准。

## 目标

- K3s 负责基础设施编排与稳定寻址。
- 独立 etcd 负责业务控制状态：选主、Epoch、路由和交易开关。
- 订单、撮合、WAL 与成交事件只走 Pod 间 TCP/gRPC 数据面。

## 阶段 1：控制面分层

- 增加统一 `ControlPlane` 接口。
- etcd 实现 Lease 选主、严格单调 Epoch、RouteCache Watch 与服务注册。
- K3s 模块仅保留基础设施元数据与 CoreDNS 地址解析。
- 删除 K3s Lease 业务选主和 ConfigMap 业务状态。

## 阶段 2：撮合与网关接入

- Gateway 使用 etcd Watch 驱动的本地快照选择 shard Leader。
- Matching Core 通过 etcd 竞选 Leader，并在 Lease 丢失时停止接单。
- 请求携带 `ExpectedEpoch`，旧主写入被 Fencing。
- 正常下单路径不调用 K3s API 或 etcd。

## 阶段 3：部署与联调

- 3 节点 K3s 集群运行 StatefulSet、Headless Service 和 Local PV。
- 独立 3 副本 etcd 集群保存 `/exchange/v1/` 业务控制状态。
- 初始化交易开关、market 映射与 shard 路由。
- 验证 Pod DNS、跨节点复制和服务注册。

## 阶段 4：故障与性能验证

- 强杀 Leader、隔离节点、注入弱网和半开连接。
- 验证 Epoch 严格递增、旧主写入被拒绝、Porcupine 线性一致性通过。
- 记录切主延迟、p50/p99/p999、Watch 收敛、CPU、RSS、Go heap、GC 暂停和内存碎片。
- 测试日志归档到 `docs/testing/YYYY-MM-DD-control-plane/`。
- staging 完整集成测试通过后再合并到 `distributed-migration`，最终进入 `main`。
