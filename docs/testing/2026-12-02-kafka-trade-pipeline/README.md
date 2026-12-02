# Kafka 成交事件双写链路测试 - 2026-12-02

## 范围

- 分支：`feat/trade-events`
- Kafka：Apache Kafka 4.3.2，单节点 KRaft，systemd 管理。
- ClickHouse：24.8.14.39 LTS。
- MySQL：8.0.46。
- Go Kafka client：`segmentio/kafka-go v0.4.48`。
- 验证本地 outbox -> Dispatcher -> `trade-events` -> 两个独立 Consumer Group
  -> ClickHouse/MySQL 的完整链路。

## Topic 与 Consumer Group

| Topic | 分区 | 副本 | 保留 |
| --- | ---: | ---: | ---: |
| `trade-events` | 12 | 1 | 7 天 |
| `trade-events.clickhouse.dlq` | 6 | 1 | 14 天 |
| `trade-events.mysql.dlq` | 6 | 1 | 14 天 |

| Consumer Group | 目标 |
| --- | --- |
| `trade-events-clickhouse-v1` | ClickHouse `market_trades` |
| `trade-events-mysql-v1` | MySQL `user_trades`，每条成交扩为 Maker + Taker |

实际 topic 配置、consumer group lag 和清理后 offset：

- `topic-trade-events.log`
- `topic-clickhouse-dlq.log`
- `topic-mysql-dlq.log`
- `topic-configs.log`
- `final-consumer-lag.log`
- `post-cleanup-verification.log`

测试结束后三个 topic 已重建为空，测试 consumer group 已删除，避免测试消息被
未来的正式 consumer group 再次消费。

## 命令

```sh
set -a
source /etc/crypto-exchange/mysql.env
source /etc/crypto-exchange/clickhouse.env
source /etc/crypto-exchange/kafka.env
set +a

cd source/backend-final
go test -count=1 -v -race ./...
go vet ./...
make build

go test -count=1 -v -race -tags=integration \
  ./internal/messaging/kafka

go test -count=1 -v -race -tags=integration \
  ./internal/storage/clickhouse \
  ./internal/storage/mysql
```

## 结果

| 项目 | 结果 |
| --- | --- |
| 全量单元测试 + race | 通过 |
| `go vet ./...` | 通过 |
| `make build` | 通过 |
| Kafka 独立双消费组 | 通过 |
| Outbox Dispatcher + Kafka + 双库端到端 | 通过 |
| 同一成交重复投递 | ClickHouse 1 行、MySQL 2 行，幂等通过 |
| 同键不同内容冲突 | MySQL DLQ，原 2 行不变 |
| MySQL 毒消息 DLQ | 通过 |
| Consumer group lag 计算 | 通过，最终 pipeline group LAG=0 |
| 跨库 trade_id 完整性对账 | 缺 Taker 时失败，补齐后通过 |
| race warning | 0 |
| Kafka server ERROR/FATAL | 0 |
| 应用崩溃 | 0 |
| swap 使用 | 0 |

## 全量测试指标

- Wall time：21.33 s
- User CPU：59.22 s
- System CPU：3.91 s
- CPU 利用率：295%
- 最大 RSS：236,920 KiB
- Major page faults：113
- Minor page faults：371,429
- `go vet`：0.34 s，最大 RSS 42,212 KiB
- `make build`：0.24 s，最大 RSS 36,560 KiB

日志：

- `race-tests.log`
- `race-tests.time.log`
- `go-vet.log`
- `go-vet.time.log`
- `build.log`
- `build.time.log`

## Kafka 端到端测试

最终干净 topic 测试使用 Snappy 压缩：

- 4 个 Kafka/messaging 测试通过。
- 带编译的 `go test` Wall time：6.53 s，最大 RSS 249,652 KiB。
- 独立测试进程：5.38 s，最大 RSS 73,184 KiB。
- 独立测试进程 CPU 利用率：15%。
- 无 swap。

测试覆盖：

- Dispatcher 从 outbox 读取、批量发布并推进独立 cursor。
- 两个 Consumer Group 分别收到同一事件。
- Group lag 从 committed offset 与 LEO 计算。
- 毒消息有界重试后写入 MySQL DLQ。
- 重复投递经完整链路后仍只有 ClickHouse 1 行、MySQL 2 行。
- 同一 `(user_id, trade_id, order_id)` 但价格不同会被识别为不可重试冲突，
  写入 `trade-events.mysql.dlq`，且不会修改原成交。

日志与 Profile：

- `kafka-integration-final.log`
- `kafka-integration-final.time.log`
- `kafka-integration-process-cpu.pprof`
- `kafka-integration-process-cpu-top.txt`
- `kafka-integration-process-mem.pprof`
- `kafka-integration-process-mem-top.txt`

CPU profile 中 race runtime 占主要部分，Kafka 客户端没有形成单独热点。
总 CPU sample 为 510ms/3.17s，测试整体 CPU 利用率较低。

## 内存与 GC

Kafka 集成测试进程累计分配约 57.6 MiB：

- `Outbox.ReadAfter`：21.4 MiB，主要来自事件解码和临时记录切片。
- Dispatcher：4.9 MiB。
- Kafka client metadata/API 与缓冲：约 9 MiB。
- Snappy reader/writer：约 1.5 MiB。

HTTP/DB 测试进程 RSS 73 MiB。使用 Snappy 的干净 topic 没有出现此前历史 LZ4
消息导致的 208 MiB LZ4 block 累计分配。

端到端链路以 `-count=3`、`GODEBUG=gctrace=1` 运行：

- 单次 pipeline 测试 1.19-1.39 s。
- 活跃堆约 4-10 MiB。
- GC CPU 通常为 0%-2%。
- 最大 RSS：187,760 KiB。
- 未观察到堆持续增长。

日志：

- `kafka-pipeline-gc.log`
- `kafka-pipeline-gc.time.log`

## 存储集成测试

MySQL 与 ClickHouse 真实集成测试全部通过：

- ClickHouse `ReplacingMergeTree` 重复写入 `FINAL` 后为 1 行。
- MySQL 跨消息重复和同批重复均保持 2 行。
- `user_trades` 的 `(user_id, trade_id, order_id)` 幂等键有效。
- Wall time：9.92 s。
- 最大 RSS：158,212 KiB。
- CPU 利用率：97%。

日志：

- `storage-integration.log`
- `storage-integration.time.log`

## Kafka JVM

最终观察：

- cgroup `MemoryCurrent`：约 655 MiB。
- cgroup `MemoryPeak`：约 656 MiB。
- JVM Old 区占用：约 19.2% / 1024 MiB。
- Young GC：9 次，累计 43ms。
- Full GC：0。
- Concurrent GC：4 次，累计 5ms。

日志：

- `kafka-resources.log`
- `kafka-resources-final.log`
- `kafka-gc-tail.log`
- `kafka-server-errors.log`

`jcmd GC.heap_info` 在当前 systemd 安全配置下无法 attach；`jstat` 可正常读取 GC
统计，因此以 `jstat` 和 GC log 为准。

## 已发现问题

### 1. MySQL 1869 导致两路短暂割裂

最初使用多行 `INSERT ... ON DUPLICATE KEY UPDATE id = id`。当同一 Kafka batch
包含重复事件时，MySQL 报：

```text
Error 1869: Auto-increment value in UPDATE conflicts with internally generated values
```

现象正好是 ClickHouse 已写入 1 行，而 MySQL 持续重试。修复：

- DAO 在批内先按 `(user_id, trade_id, order_id)` 去重。
- 冲突更新改为 `trade_id = trade_id`，不显式更新自增主键。

修复后同批重复、跨批重复和完整 Kafka 重投均通过。

当前写入事务会在 `INSERT` 后重新读取并逐字段核对。相同唯一键但内容不同返回
`trade.ErrIdempotencyConflict`，Consumer 不进行退避重试，直接写 MySQL DLQ。

### 2. 完整性对账

新增 `cmd/tradereconcile`：

- 从 ClickHouse 读取最近窗口的公共 `trade_id`。
- 在 MySQL 各 shard 聚合每个成交的 Maker/Taker 行数。
- 只有 `total=2, maker=1, taker=1` 才通过。
- `user_trades` 增加 `trade_id` 索引，避免对账任务只能全表扫描。

验证时先只写入 Maker，命令返回：

```text
incomplete trade_id=1796221600000000000 total=1 maker=1 taker=0
reconcile failed: checked=1 incomplete=1
```

补齐 Taker 后再次执行为：

```text
reconcile passed: checked=1 lookback=1h0m0s
```

日志：

- `reconcile-missing.log`
- `reconcile-repaired.log`
- `reconcile-service.log`

### 3. kafka-go Reader 的 group lag API 不可用

`Reader.ReadLag` 在 Consumer Group 模式下固定返回 `errNotAvailableWithGroup`。
已改为独立 `GroupLagReader`：

- Metadata 获取 topic partitions。
- FindCoordinator 找 group coordinator。
- OffsetFetch 读取 committed offsets。
- ListOffsets 读取每个 leader 的 first/last offsets。
- 汇总 `LEO - committed`，未提交分区从 first offset 起算。

### 4. Kafka 4.3 topic alter 命令变化

Kafka 4.3 的 `kafka-topics.sh --alter` 不再接受 `--config`。`topics.sh` 已改为：

- `kafka-topics.sh` 创建 topic。
- `kafka-configs.sh` 更新 retention 和 min ISR。

### 5. 历史 LZ4 消息放大内存 Profile

复用已有 topic 测试时，历史 LZ4 消息使 LZ4 block 缓冲贡献约 208 MiB 分配。
新建干净 topic 后，Snappy 最终 Profile 总分配约 46 MiB、RSS 69 MiB。当前 Producer
使用 Snappy；该对比受历史消息数量影响，不能解释为单纯的压缩算法差异。

## 性能瓶颈与后续

- Outbox 读取目前由 WAL 全局读锁串行化。单机课程规模可用，高吞吐时应收紧
  record 批大小或实现独立只读 segment snapshot。
- Dispatcher 与两个存储消费者当前同进程运行。staging 应拆成独立进程，分别
  扩容和限流。
- 单 broker、RF=1、min ISR=1 无高可用。Kafka 或磁盘故障会暂停整条异步链路。
- Kafka Xms 固定 1 GiB，单机 cgroup 常驻约 650 MiB。K8s 阶段需按流量重新设定
  heap 和容器 limit。
- 本次仅验证短时正确性和资源状态，不能替代长时间积压、broker 重启和 DLQ 回放
  压测。

## MySQL 与 ClickHouse 对照

同规模 20 万行热缓存基准见：

```text
docs/testing/2026-12-02-trade-events/README.md
```

结论：小规模热缓存下 MySQL 覆盖索引聚合和点查更快，但存储占用约高 49 倍；
长期公共行情仍应由 ClickHouse 存储，用户订单详情继续走 MySQL。
