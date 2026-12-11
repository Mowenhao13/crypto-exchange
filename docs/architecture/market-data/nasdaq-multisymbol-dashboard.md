# NASDAQ 多标的 Grafana Dashboard 面板说明

本文说明 `Crypto Exchange Soak` dashboard 中 34 个数据面板的指标含义、
查询口径和判读方法。Dashboard 源文件为：

```text
deploy/monitoring/grafana/dashboards/crypto-exchange-soak.json
```

Dashboard UID：

```text
crypto-exchange-soak
```

## 数据来源

Dashboard 查询 Prometheus，Prometheus 当前抓取两个由 OpenTelemetry
exporter 提供的 HTTP metrics endpoint：

| Job | 进程 | 地址 | 主要数据 |
| --- | --- | --- | --- |
| `crypto-exchange` | Exchange | `127.0.0.1:39090` | Sequencer、WAL、账户批次、订单簿、进程指标 |
| `crypto-exchange-soak` | NASDAQ ITCH replay loader | `127.0.0.1:39091` | ITCH 消费、命令提交、提交延迟、重放队列 |

OpenTelemetry 指标名称中的点号会被导出为 Prometheus 下划线，例如：

```text
crypto.exchange.sequencer.in_flight
=> crypto_exchange_sequencer_in_flight
```

计数器通常带有 `_total` 后缀。

## 判读约定

- `rate(metric[1m])` 表示最近 1 分钟的每秒平均增长速率。
- `histogram_quantile(..., rate(...bucket[5m]))` 表示根据最近 5 分钟
  直方图桶估算的分位数。
- `sum(...)` 会合并所有实例标签，保留跨市场或跨进程的总量。
- `or vector(0)` 用于在指标尚未产生样本时补一条 0，避免面板显示
  `No data`。因此观察到 0 时，也应确认目标本身是 `UP`。
- `topk(n, metric)` 只显示每个采样时刻排名最高的 n 条时间序列，排名变化时
  图例可能随之变化。
- `crypto_exchange_market_active_orders`、
  `crypto_exchange_market_depth_bid_levels` 和
  `crypto_exchange_market_depth_ask_levels` 带有 `market` 标签，但只发布
  最活跃或非空的 256 个市场。没有进入前 256 的市场不会产生独立序列。
- 聚合指标如 `crypto_exchange_market_orders_active_total` 和
  `crypto_exchange_market_depth_*_levels_total` 仍覆盖全部市场。
- “累计最大值”类指标是进程启动以来的 high-water mark，不会自动下降；
  要观察当前批次大小或当前最大延迟，不能只看这类指标。

## 请求链路

这些面板对应以下处理链路：

```text
ITCH 文件
  -> ITCH Reader
  -> replay worker
  -> UDS Append
  -> Account reserve
  -> Sequencer admission
  -> WAL durable append
  -> Market matching
  -> Trade/event processing
  -> Account settlement
```

出现吞吐下降时，应先定位链路中增长最快的队列，而不是直接调整重放倍率。

## Overview 面板

### 1. Metrics Targets

类型：Stat

查询：

```promql
up{job=~"crypto-exchange.*"}
```

含义：

- Prometheus 是否能成功抓取 Exchange 和 ITCH replay loader。
- `1` 表示 metrics endpoint 可达且最近一次抓取成功。
- `0` 表示目标不可达、端口未监听或抓取超时。

判读：

- 两个目标都应为 `1`。
- 该面板只能证明 metrics endpoint 存活，不能证明 sequencer、WAL、MySQL
  或撮合逻辑健康。
- 目标为 `0` 时，其他依赖该 job 的面板可能同时断图。

### 2. Soak Throughput and Errors

类型：Time series

查询：

```promql
sum(rate(crypto_exchange_itch_messages_total[1m]))
sum(rate(crypto_exchange_itch_errors_total[1m]))
sum(rate(crypto_exchange_itch_commands_total[1m]))
sum(rate(crypto_exchange_market_trades_total[1m]))
max(crypto_exchange_itch_command_rate) or vector(0)
max(crypto_exchange_itch_average_command_rate) or vector(0)
```

含义：

- `ITCH messages/s`：loader 每秒从二进制 ITCH 文件读取并解码的消息数。
- `ITCH errors/s`：ITCH 消息解码或命令提交错误的速率。
- `exchange commands/s`：最近 1 分钟的瞬时命令提交速率。
- `AIMD target commands/s`：rate limiter 当前目标值；固定速率测试时通常等于目标。
- `run-average commands/s`：本次 replay 从启动到当前时刻的累计
  `commands / elapsed_seconds`，也就是报告和测试表中使用的“实际平均速率”。
- `trades/s`：matching core 每秒产生的成交数。

判读：

- 这是判断整体处理速度的第一层面板。
- `commands/s` 可能高于 `messages/s`。一条 ITCH 消息可能被转换为多个
  Exchange 命令，例如执行后 IOC 下单、撤单后补单、worker 容量淘汰时的撤单。
- 输入倍率很高但 `messages/s` 很低时，通常表示 loader 已被下游队列或同步
  UDS 请求反压，而不是文件读取速度不足。
- `trades/s` 低不一定是故障。NASDAQ 重放主要是 maker 挂单和撤单，
  只有可成交的 taker 命令才会产生成交。

### 3. Submission Latency p99

类型：Time series

查询：

```promql
histogram_quantile(
  0.99,
  sum(rate(crypto_exchange_itch_batch_duration_seconds_bucket[5m])) by (le)
) * 1000

histogram_quantile(
  0.99,
  sum(rate(crypto_exchange_itch_batch_attempt_duration_seconds_bucket[5m])) by (le)
) * 1000
```

含义：

- `batch_duration` 是端到端提交 p99，包含 rate limiter、信号量、编码、UDS
  往返、资金冻结、sequencer admission、WAL durability、撮合及响应。
- `batch_attempt_duration` 是实际一次 UDS attempt 的 p99，不计入 rate limiter
  排队；面板同时展示两者可以区分限速排队和真实 Exchange RPC 延迟。
- 它仍不表示纯撮合引擎内部延迟，也不表示网络外部客户端延迟。

判读：

- 应结合 p50/p95 和队列面板判断长尾来源。
- 队列为空但 p99 高，通常表示 MySQL 事务、WAL fsync 或短时调度停顿。
- p99 高且 ITCH 队列持续增长时，说明提交速率低于 replay 生产速率。

注意：

- 该面板重复展示了面板 13 中的 p99，保留它是为了在总览区快速看到核心 SLO。

### 4. Matching State and Queues

类型：Time series

查询：

```promql
crypto_exchange_market_orders_active_total
crypto_exchange_itch_live_orders
crypto_exchange_sequencer_in_flight
crypto_exchange_sequencer_ingress_queue_depth
crypto_exchange_sequencer_ordering_queue_depth
crypto_exchange_itch_queue_depth
crypto_exchange_account_queue_depth
```

含义：

- `total active orders`：全部市场 orderbook 中当前 resting order 的总数。
- `ITCH live orders`：loader 本地记录的 ITCH 逻辑存活订单数。
- `in flight`：已经进入 sequencer admission、但尚未完成处理的命令数。
- `ingress queue`：等待进入 sequencer admission 的命令数。
- `ordering queue`：已分配顺序、等待 WAL durability 的命令批次数量。
- `ITCH replay queue`：loader 中等待 worker 处理的 ITCH 消息数。
- `account queue`：等待单一写入器提交到 MySQL 的账户操作数。

判读：

- 正常情况下，`in flight`、sequencer 队列和 account queue 应接近 0。
- `ITCH replay queue` 在高负载下可能持续非零。若它稳定增长且 Exchange
  队列为空，瓶颈通常位于 loader 并发、标的路由或同步 UDS 等待。
- `ordering queue` 增长表示 WAL 持久化速度跟不上排序速度。
- `account queue` 增长表示账户单写事务成为下游瓶颈。
- `total active orders` 与 `ITCH live orders` 的差异表示真实 orderbook
  与 replay 逻辑订单视图不一致，可能来自订单被跳过、撤单失败、
  `order not found`、容量淘汰或数据源缺失。

### 5. Memory

类型：Time series

查询：

```promql
process_resident_memory_bytes{job=~"crypto-exchange.*"}
go_memory_used_bytes{job=~"crypto-exchange.*",go_memory_type="other"}
go_memory_used_bytes{job=~"crypto-exchange.*",go_memory_type="stack"}
go_memory_gc_goal_bytes{job=~"crypto-exchange.*"}
go_memory_limit_bytes{job=~"crypto-exchange.*"}
```

含义：

- `RSS`：进程实际驻留物理内存，包含 Go heap、栈、runtime metadata、
  映射页和其他进程内存。
- `other`：OpenTelemetry runtime 指标中的非栈内存部分，主要是 heap
  相关使用量，但不能等同于完整 RSS。
- `stack`：Go goroutine 栈占用的内存。
- `GC goal`：Go runtime 下一次 GC 目标 heap 大小。
- `memory limit`：当前 Go runtime 的软内存上限，通常是 `GOMEMLIMIT`。

判读：

- 全市场运行时，goroutine 栈内存会随市场和 worker 数量上升。
- `RSS` 持续上升但 `other` 稳定，可能是 runtime、线程、映射或内存碎片。
- `other` 接近 GC goal 时，GC 会更积极。
- `RSS` 接近 memory limit 时，应关注 OOM、GC 抖动和对象长期存活问题。
- 活跃订单持续增加时，orderbook、loader order map 和账户状态增长属于预期，
  但增长斜率应与订单量大致相关。

### 6. Goroutines and File Descriptors

类型：Time series

查询：

```promql
go_goroutine_count{job=~"crypto-exchange.*"}
process_open_fds{job=~"crypto-exchange.*"}
```

含义：

- goroutine 数量：Go runtime 当前存活的 goroutine 总数。
- open FDs：进程当前打开的文件描述符数量，包括 socket、WAL segment、
  数据库连接和普通文件。

判读：

- 全市场模式会为每个市场创建 sequencer 和 eventstream 常驻 goroutine，
  因此 Exchange 的 goroutine 数会随市场数线性增长。
- goroutine 或 FD 持续单调增长且不随流量回落，可能表示泄漏。
- FD 快速接近 systemd `LimitNOFILE` 时会导致 UDS、日志或 WAL 打开失败。
- 该面板包含两个 job，图例中的 `crypto-exchange` 和
  `crypto-exchange-soak` 应分别观察。

### 7. Durability Progress

类型：Time series

查询：

```promql
crypto_exchange_wal_durable_index
crypto_exchange_wal_last_index
```

含义：

- durable WAL index：最近一个已经完成 `fdatasync` 的命令索引。
- latest WAL index：WAL 中最近观察到的命令索引。

判读：

- 正常情况下两条线应基本重合。
- `latest - durable` 持续增大，表示已有更多记录写入，但 durability 没有跟上。
- 两者持续不动，但仍有命令进入，说明 sequencer 或 WAL pipeline 可能停滞。
- 该面板展示索引值，不直接展示 WAL 文件字节数。

### 8. NASDAQ Market Coverage

类型：Stat

查询：

```promql
crypto_exchange_market_configured
crypto_exchange_market_active
crypto_exchange_market_orders_active_total
crypto_exchange_itch_live_orders
```

含义：

- configured markets：Exchange 启动时创建了多少个市场。
- markets with resting orders：至少存在一个 resting order 的市场数。
- total resting orders：所有市场当前 resting order 总数。
- ITCH logical live orders：loader 认为仍存活的 ITCH 订单数。

判读：

- configured markets 应在运行期间保持稳定。
- active markets 上升表示 replay 正在覆盖更多标的。
- total resting orders 与 ITCH live orders 不应长期出现无法解释的巨大偏差。
- 全市场测试中，configured markets 可以是 12,056，而 active markets 只占一部分，
  因为同一时刻只有部分标的具有挂单。

### 9. Top Active NASDAQ Markets

类型：Time series

查询：

```promql
topk(10, crypto_exchange_market_active_orders)
```

含义：

- 每个已发布市场当前 resting order 数量。
- 面板只显示当前排名最高的 10 个市场。

判读：

- 用于识别热市场、订单集中度以及单市场拥塞。
- 某个市场订单数远高于其他市场时，该市场对应的单 worker 路径更容易形成
  head-of-line blocking。
- 排名变化会导致图例切换，历史图上不同时间段显示的标的可能不同。

限制：

- 原始 `crypto_exchange_market_active_orders` 只保留最活跃或非空的 256 个
  market label。
- 本面板的 top 10 是这 256 个市场内部的 top 10，而不是对全部 12,056 个市场
  做精确 topk。

### 10. Unified Account and Projection Pressure

类型：Time series

查询：

```promql
rate(crypto_exchange_sequencer_sequenced_total[1m])
max(crypto_exchange_account_unified_command_index)
max(crypto_exchange_account_projection_lag)
max(crypto_exchange_account_projection_lag_seconds) or vector(0)
max(crypto_exchange_account_snapshot_index)
sum(rate(crypto_exchange_account_projection_errors_total[1m])) or vector(0)
sum(rate(crypto_exchange_account_domain_errors_total[1m])) or vector(0)
```

含义：

- unified commands/s：Sequencer 每秒完成排序的撮合与账户事务数。
- unified command index：Account 状态机已提交的 Command WAL 水位。
- projection watermark gap (cmd idx)：unified command index 与成功 projection 的 command index 水位差；它是 command-index 差，不是 dirty balance 记录数。
- projection lag seconds：最老未投影命令的年龄；Prometheus 告警以该时间指标为准。
- account snapshot index：最近 Account snapshot 覆盖的统一命令水位。
- projection errors/s：compact balance UPSERT 失败速率。
- domain errors/s：余额不足、reservation 冲突等确定性业务拒绝。

判读：

- Unified command index 应持续前进。
- Projection lag 持续增长表示 MySQL 脏余额 UPSERT 落后，但不阻塞撮合。
- Projection error 增长需要立即检查 MySQL；domain error 需要结合余额模型判断。

注意：

- Compact projection 不写逐笔 ledger，余额热表与历史流水需分别检查。

### 11. NASDAQ Market Depth Coverage

类型：Time series

查询：

```promql
crypto_exchange_market_depth_bid_levels_total
crypto_exchange_market_depth_ask_levels_total
sum(crypto_exchange_market_active_orders)
```

含义：

- bid levels：全部市场的 bid price level 总数。
- ask levels：全部市场的 ask price level 总数。
- published active orders：只对有 `market` label 的已发布市场求和。

判读：

- bid/ask level 总量用于观察市场深度是否持续形成。
- bid 与 ask 长期严重不对称，可能是 replay 数据侧偏斜、成交不完整或下单映射问题。
- 深度 level 数增长通常慢于订单数，因为同一价格上的多个订单只产生一个 price level。
- published active orders 不是全部 resting orders。它只覆盖 256 个已发布市场，
  应与面板 8 的 total resting orders 区分。

## Submission Pipeline 面板

### 12. Sequencer Admission and Rejections

类型：Time series

查询：

```promql
sum(rate(crypto_exchange_sequencer_accepted_total[1m])) or vector(0)
sum(rate(crypto_exchange_sequencer_sequenced_total[1m])) or vector(0)
sum(rate(crypto_exchange_sequencer_rejected_overload_total[1m])) or vector(0)
sum(rate(crypto_exchange_sequencer_rejected_in_flight_total[1m])) or vector(0)
sum(rate(crypto_exchange_sequencer_rejected_ingress_full_total[1m])) or vector(0)
```

含义：

- accepted/s：通过 admission 进入 sequencer 的命令速率。
- sequenced/s：成功获得权威顺序号的命令速率。
- overload rejects/s：sequencer 总容量耗尽导致的拒绝速率。
- in-flight rejects/s：达到最大 in-flight admission 限制导致的拒绝速率。
- ingress-full rejects/s：有界 ingress ring 已满导致的拒绝速率。

判读：

- 健康状态下 accepted 与 sequenced 应基本一致，拒绝速率应为 0。
- accepted 持续高于 sequenced，表示命令已进入但排序处理跟不上。
- in-flight rejects 增长表示下游完成速度不足，命令占满了 admission 窗口。
- ingress-full rejects 增长表示请求到达速率超过 admission 消费速率。
- overload rejects 是更高层的容量保护，通常与上述压力同时出现。

### 13. Submission Latency Quantiles

类型：Time series

查询：

```promql
histogram_quantile(0.50, ...) * 1000
histogram_quantile(0.95, ...) * 1000
histogram_quantile(0.99, ...) * 1000
histogram_quantile(0.99, ...attempt_duration... ) * 1000
```

含义：

- loader 观察到的 UDS Append p50、p95、p99 延迟，单位为毫秒。
- 面板同时展示纯 UDS attempt p99，避免把 rate limiter 排队误判为 Exchange
  内部慢路径。
- 统计窗口为最近 5 分钟。

判读：

- p50 上升通常表示常态处理变慢，例如 MySQL 批次事务变慢或 WAL fsync 变慢。
- p99 远高于 p50 表示长尾，常见原因包括锁等待、GC、磁盘抖动和调度延迟。
- 该延迟包含完整业务链路，不能直接作为 matching engine 内部延迟使用。

注意：

- 样本量很低时，histogram quantile 可能暂时没有有效结果。
- 负载停止后，5 分钟窗口仍会保留一段历史，读数不会立即归零。

### 14. ITCH Command Pipeline

类型：Time series

查询：

```promql
sum(rate(crypto_exchange_itch_messages_total[1m])) or vector(0)
sum(rate(crypto_exchange_itch_commands_total[1m])) or vector(0)
sum(rate(crypto_exchange_itch_errors_total[1m])) or vector(0)
max(crypto_exchange_itch_active_cancel_rate) or vector(0)
max(crypto_exchange_itch_passive_cancel_rate) or vector(0)
```

含义：

- ITCH messages/s：loader 解码并消费的 ITCH 消息速率。
- exchange commands/s：loader 向 Exchange 提交的命令速率。
- ITCH errors/s：消息解码、命令编码或 UDS 提交错误速率。
- active cancel rate/s：由 ITCH `Cancel`、`Delete` 或 `Replace` 主动触发的撤单平均速率。
- passive cancel rate/s：为遵守 replay 未完成订单上限而被动淘汰订单的平均速率。

判读：

- messages 与 commands 的比例反映一条 ITCH 消息被转换成了多少 Exchange 操作。
- commands 明显高于 messages 时，通常存在撤单补单、IOC 执行或容量淘汰操作。
- messages 很高但 commands 很低，可能是在跳过不支持的 symbol、无 stock locate
  或非订单生命周期消息。
- errors 非零时应结合当前 run 的 `itch-replay.log` 判断原因。

## Persistence and Process 面板

### 15. WAL Throughput and Durability Lag

类型：Time series

查询：

```promql
sum(rate(crypto_exchange_wal_records_total[1m])) or vector(0)
sum(rate(crypto_exchange_wal_batches_total[1m])) or vector(0)
max(crypto_exchange_wal_last_index - crypto_exchange_wal_durable_index) or vector(0)
max(crypto_exchange_wal_durable_index - crypto_exchange_wal_base_index) or vector(0)
```

含义：

- WAL records/s：每秒完成 durable append 的命令记录数。
- WAL batches/s：每秒完成的 durable WAL 批次数。
- durability lag records：latest index 与 durable index 的差值。
- retained WAL records：durable index 与 base index 的差值。

判读：

- records/s 与 Exchange command admission 速率应大致匹配。
- batches/s 用于判断 group commit 是否有效。records/batches 越大，单次
  fsync 摊薄越好。
- durability lag 应短暂出现并快速回落。持续增长表示 WAL I/O 落后。
- retained WAL records 在没有 snapshot truncation 时会持续增长。

注意：

- retained WAL records 是逻辑记录数量，不是 WAL 文件字节数。
- 当前 lightweight 全市场模式关闭了逐市场 snapshot，因此 base index 可能长期不变，
  需要同时监控磁盘剩余空间。

### 16. Unified Account Errors and Lag

类型：Time series

查询：

```promql
sum(rate(crypto_exchange_account_domain_errors_total[1m])) or vector(0)
max(crypto_exchange_account_projection_lag) or vector(0)
max(crypto_exchange_account_projection_lag_seconds) or vector(0)
```

含义：

- domain errors/s：统一账户状态机返回的确定性业务拒绝。
- projection watermark gap (cmd idx)：MySQL compact balance projection 尚未覆盖的 command-index 水位差，不是记录数。
- projection lag seconds：积压持续时长；超过 1 秒并持续 30 秒触发 warning。

判读：

- Domain error 突增通常来自余额、reservation 幂等或资金配置变化。
- Projection lag seconds 持续大于 1 秒时，应先检查 MySQL commit 延迟和投影错误日志；绝对 command lag 只用于判断积压规模。
- 该面板不参与 submission latency 的准入判断。

### 17. Process CPU, Threads and FDs

类型：Time series

查询：

```promql
sum(rate(process_cpu_seconds_total{job="crypto-exchange"}[1m])) or vector(0)
process_threads{job=~"crypto-exchange.*"}
process_open_fds{job=~"crypto-exchange.*"}
```

含义：

- exchange CPU cores：Exchange 最近 1 分钟平均使用的 CPU 核数。
- threads：两个 Go 进程各自创建的 OS 线程数。
- open FDs：两个进程各自的打开文件描述符数。

判读：

- Exchange CPU 很低但队列增长，瓶颈通常不是 CPU，而是锁、数据库、I/O 或串行等待。
- CPU 接近机器总核数时，需要检查 GC、goroutine 调度和单市场 worker 热点。
- threads 持续增长可能来自阻塞 syscall、cgo 或 runtime 调度压力。
- FD 应远低于 systemd 限制，并保持稳定。

注意：

- 该面板只统计 Exchange 的 CPU，threads 和 FDs 则同时显示两个 job。

## Market Structure 面板

### 18. NASDAQ Market Participation

类型：Stat

查询：

```promql
(crypto_exchange_market_active / crypto_exchange_market_configured) * 100
crypto_exchange_market_active
count(crypto_exchange_market_active_orders > 0)
sum(crypto_exchange_market_orders_active_total)
  / sum(crypto_exchange_market_active)
```

含义：

- active coverage %：有 resting order 的市场占全部配置市场的百分比。
- active markets：有 resting order 的市场数量。
- published market series：当前实际带有 `market` label 的市场序列数。
- avg orders / active market：平均每个活跃市场的 resting order 数。

判读：

- active coverage 低不一定是异常。全市场回放在任一时刻通常只触及部分标的。
- published market series 最大为 256。若 active markets 高于 256，
  两者差值就是被 Prometheus 基数上限截断的市场数。
- avg orders 快速上升表示订单集中在较少市场，可能需要关注单市场热点。
- 平均订单数下降但总订单数上升，通常表示 replay 正在扩展到更多标的。

### 19. Top Market Order Concentration

类型：Bar gauge

查询：

```promql
topk(12, crypto_exchange_market_active_orders)
```

含义：

- 当前 resting order 最多的 12 个已发布市场。

判读：

- 用来快速识别订单热点、单市场队列压力和不均衡的 symbol 分布。
- 某个市场远高于其他市场时，该市场 worker 更容易成为吞吐瓶颈。
- 该面板是瞬时值，不显示历史走势。

限制：

- 只在最多 256 个已发布市场中排名。
- 未发布市场即使订单更多，也不会出现在该 bargauge 中。

### 20. Top Market Depth Imbalance

类型：Bar gauge

查询：

```promql
topk(
  12,
  abs(
    crypto_exchange_market_depth_bid_levels
    - crypto_exchange_market_depth_ask_levels
  )
)
```

含义：

- bid price level 数与 ask price level 数之差的绝对值最大的 12 个市场。

判读：

- 高值表示买卖盘价格层级数量不均衡。
- 该指标只比较 level 数量，不比较每个 level 的订单量或数量规模。
- 使用 `abs()` 后看不出方向。高值可能代表 bid-heavy，也可能代表 ask-heavy。
- 要判断方向，应额外查看对应市场的 bid/ask level 原始值。

限制：

- 只在最多 256 个已发布市场中排名。

## Backpressure and Failures 面板

### 21. Queue Saturation and Backpressure

类型：Time series

查询：

```promql
crypto_exchange_sequencer_in_flight
crypto_exchange_sequencer_ingress_queue_depth
crypto_exchange_sequencer_ordering_queue_depth
crypto_exchange_itch_queue_depth
crypto_exchange_account_queue_depth
```

含义：

- sequencer in flight：admission 后尚未完成的命令数。
- ingress queue：等待 sequencer admission 的命令数。
- ordering queue：等待 durable WAL 的顺序批次数量。
- ITCH replay queue：等待 ITCH worker 处理的消息数。
- account queue：等待账户单写事务处理的命令数。

判读：

- 所有队列都接近 0 且吞吐正常，表示生产与消费基本平衡。
- ITCH queue 单独增长：上游 loader worker 并发、标的路由或同步 UDS 等待不足。
- ingress queue 增长：sequencer admission 消费不足。
- ordering queue 增长：WAL durability 落后。
- account queue 增长：MySQL 单写账户事务落后。
- in-flight 长期接近上限时，应同时检查 admission 拒绝和提交延迟。

注意：

- 这些队列都可近似按“条目数”理解，但容量和单条成本不同，不能只按数值大小
  直接判断哪个更严重。
- ITCH queue 和 Exchange 队列来自不同 job，断图时应先检查 Metrics Targets。

### 22. Error Taxonomy

类型：Time series

查询：

```promql
sum(rate(crypto_exchange_sequencer_rejected_overload_total[1m])) or vector(0)
sum(rate(crypto_exchange_sequencer_rejected_in_flight_total[1m])) or vector(0)
sum(rate(crypto_exchange_sequencer_rejected_ingress_full_total[1m])) or vector(0)
sum(rate(crypto_exchange_account_domain_errors_total[1m])) or vector(0)
sum(rate(crypto_exchange_account_failed_batches_total[1m])) or vector(0)
sum(rate(crypto_exchange_itch_errors_total[1m])) or vector(0)
```

含义：

- sequencer overload：sequencer 总容量耗尽导致的高层拒绝。
- sequencer in-flight：达到 admission 并发上限导致的拒绝。
- sequencer ingress-full：ingress ring 满导致的拒绝。
- account business rejects：确定性账户业务拒绝。
- account failed batches：MySQL、超时或基础设施错误导致的批次失败。
- ITCH errors：重放端的解码、编码或提交错误。

判读：

- 基础设施类错误应优先处理：
  `account failed batches`、`ITCH errors`。
- `sequencer in-flight` 和 `ingress-full` 通常表示真实容量不足或下游停顿。
- `overload` 常是最终保护动作，可能同时伴随另外两类 sequencer 拒绝。
- 业务拒绝不一定代表代码故障。例如余额不足可能是账户规模、资产初始化或
  replay 数据映射问题。
- 错误为 0 不代表没有数据丢失，还应比较 active orders、ITCH live orders、
  skipped 数量和 run summary。

### 23. Submission Latency Overflow (>10s)

类型：Stat

查询：

```promql
1 -
max(rate(crypto_exchange_itch_batch_duration_seconds_bucket{le=~"10(\\.0)?"}[5m]))
/
max(rate(crypto_exchange_itch_batch_duration_seconds_bucket{le="+Inf"}[5m]))
```

含义：

- 最近 5 分钟 batch 延迟样本中，真实耗时超过 10 秒的比例。
- 该比例直接从累计 histogram 计算，不依赖分位数插值。

判读：

- 接近 0：绝大多数 batch 能在 10 秒内完成。
- 大于 0：存在超过 10 秒的长尾。
- 大于 0.5：超过一半样本超过 10 秒，此时 p50/p95/p99 虽然仍可计算，
  但调度和容量问题已经非常明显。
- 早期 bucket 最大只到 10 秒时，Prometheus 会把超过 10 秒的样本放入
  `+Inf` bucket，导致 p50/p95/p99 看起来都固定为 10 秒。面板 23 用于显式暴露
  这个 overflow 比例。

注意：

- histogram 已扩展 `15s`、`30s`、`60s`、`120s`、`300s` bucket，新样本可以直接
  区分更长延迟。
- 历史样本不会因为 bucket 定义变化而重新分桶。

### 29. Sharded Outbox and Kafka Backlog

展示所有 persistence shard 的默认 Outbox backlog 总和、Kafka named cursor lag、
Kafka trade 发布速率和活跃 shard 数。正常稳态下 backlog 与 cursor lag 应保持在
低位；任一持续上升说明 Kafka 或下游 consumer 落后于本地 Durable Outbox。

### 30. Sharded Snapshot and Projection Watermarks

展示最近一次 shard snapshot 的耗时、已捕获最小 WAL index 和 account projection
lag。snapshot 时长应显著低于快照周期；WAL index 应随命令推进；account projection
在快速拒绝模式下可短时高于 1024，但不应伴随 failed account batches。

### 31. Replay Control Row

将控制入口与业务指标分组。Dashboard 顶部的 `Replay Control`、`Start Replay`、
`Stop Replay` 链接打开本地 replay control 服务。

### 32. Replay Controller

展示 `crypto-exchange-replayctl` 的 Prometheus target 状态。点击面板可打开控制
页面。`DOWN` 表示 Prometheus 无法访问控制服务。

### 33. Replay Runtime Units

展示 `crypto-exchange-itchreplay.service` 和
`crypto-exchange-itch-observer.service` 的 active 状态，数据来自
`crypto_exchange_replay_control_unit_active`。

### 34. Replay Actions

提供打开控制页、启动完整 replay、停止 replay 的快捷链接。启动动作会先归档旧
Exchange state，避免在既有订单簿上从头重放。

## 快速诊断顺序

### 吞吐低于预期

按以下顺序检查：

1. 面板 2 和 14：确认 messages/s、commands/s 是否真的低。
2. 面板 21：确认哪个队列在增长。
3. 面板 17：检查 Exchange 是否 CPU 饱和。
4. 面板 13：区分常态慢和长尾。
5. 面板 10 和 16：确认 MySQL 批次合并度与事务延迟。
6. 面板 9 和 19：确认是否由少数热门市场造成路由或 worker 热点。

### 订单簿状态不一致

按以下顺序检查：

1. 面板 8：比较 total resting orders 与 ITCH logical live orders。
2. 面板 22：检查 replay 或账户错误。
3. 面板 4：检查是否有积压队列导致状态尚未追平。
4. 面板 11：比较订单总量与 bid/ask level 是否持续形成。

### 延迟突然升高

按以下顺序检查：

1. 面板 13：判断 p50 和 p99 是否同时升高。
2. 面板 21：确认是否出现队列积压。
3. 面板 16：确认账户事务是否变慢。
4. 面板 15：确认 WAL durability lag 是否变大。
5. 面板 5 和 17：确认 GC、RSS、CPU、线程和 FD 是否异常。

### 错误出现

按以下顺序检查：

1. 面板 22：先区分 sequencer、account 和 ITCH 错误。
2. 面板 12：确认 admission 拒绝类型。
3. 面板 10：区分业务拒绝和基础设施批次失败。
4. 面板 14：确认 ITCH 错误是否与输入吞吐变化同时发生。
5. 查看当前 run directory 下的 `itch-replay.log`、`status.jsonl` 和
   `summary.json`。

