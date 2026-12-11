# Crypto Exchange Soak Dashboard 指标说明

本文逐项说明当前 Grafana dashboard：

```text
Crypto Exchange Soak
UID: crypto-exchange-soak
URL: http://mowenhao.tailb3fb0f.ts.net:3001/d/crypto-exchange-soak
源文件: deploy/monitoring/grafana/dashboards/crypto-exchange-soak.json
```

Dashboard 由以下部分组成：

- **Overview**：整体吞吐、错误、延迟、队列、内存、市场和账户压力；
- **Submission Pipeline**：Sequencer admission 和提交延迟；
- **Persistence and Process**：WAL、账户投影、CPU、线程和 FD；
- **Market Structure**：市场覆盖、订单集中度和深度；
- **Backpressure and Failures**：队列饱和、错误分类、超长提交延迟和持久化积压；
- **Replay Control**：replay controller 和 runtime unit 状态。

行（Row）本身不是指标面板。面板 12、16、20、24、31 是分组行；面板 34
是操作链接文本。

## 1. 数据来源和符号约定

### 1.1 Prometheus job

| job | 进程 | metrics endpoint | 主要数据 |
| --- | --- | --- | --- |
| `crypto-exchange` | Exchange | `127.0.0.1:39090` | Sequencer、WAL、账户、订单簿、进程指标 |
| `crypto-exchange-soak` | NASDAQ ITCH replay | `127.0.0.1:39091` | ITCH 读取、命令提交、延迟和 replay 队列 |
| `crypto-exchange-replayctl` | replay controller | `127.0.0.1:39092` | replay 控制服务和 systemd unit 状态 |

Prometheus 抓取的是 OpenTelemetry exporter 转换后的 Prometheus 指标。OpenTelemetry
名称中的点号变成下划线，计数器通常带 `_total` 后缀：

```text
crypto.exchange.sequencer.in_flight
=> crypto_exchange_sequencer_in_flight

crypto.exchange.itch.commands
=> crypto_exchange_itch_commands_total
```

### 1.2 查询约定

- `rate(counter[1m])`：最近 1 分钟每秒平均增量。进程重启或计数器重置时会出现尖峰或空值。
- `histogram_quantile(q, rate(bucket[5m]))`：最近 5 分钟直方图估算分位数。
  histogram 样本量很小时，结果可能失真。
- `sum(...)`：合并所有 market、shard 或 instance 标签。
- `max(...)`：多个实例或 shard 中取最大值，常用于水位和 high-water mark。
- `or vector(0)`：指标暂时没有样本时补一条 0，避免面板出现 `No data`。
  因此看到 0 不一定是真实为零，也要看 `Metrics Targets` 是否为 `1`。
- `topk(n, metric)`：每次采样只显示当前排名最高的 n 条序列，排名变化会导致图例变化。
- 计数器总量是进程生命周期累计值；进程重启后会从 0 重新开始。

### 1.3 projection watermark gap 的单位和抖动

面板中的 `projection watermark gap (cmd idx)` 对应：

```text
crypto_exchange_account_projection_lag
= unifiedIndex - projectedIndex
```

它的单位是 **command-index positions**，不是 pending account operations、dirty balance 记录数，
也不是 MySQL 待写入行数。命令索引会持续前进，而 projectedIndex 只在本轮 compact
projection 成功后推进，所以面板会出现自然锯齿。

当前 projection 周期是 100ms。在 350K commands/s 下，单周期约产生 35K 的
command-index gap；因此 `40K-100K` 的短时峰值不一定异常。应优先看
`projection lag (s)`：

- `projection lag (s) < 1s` 且 `projection errors/s = 0`：通常正常；
- `projection lag (s)` 连续 30 秒大于 1s：projection/MySQL 可能落后；
- gap 持续单调增长，同时 lag seconds 上升：说明投影水位没有追上，而不是单纯的采样锯齿。

尖峰通常来自 100ms projection 周期、MySQL commit 延迟、dirty balance 批量大小、
GC/调度停顿以及 15s Prometheus 采样与 projection 周期不同步。

### 1.4 两个容易混淆的概念

**Submission latency p99** 是稳定性预警指标，不是“订单错误的证明”。它反映
完整提交链路的排队和完成时间。

**Passive cancel rate** 是 replay 为了控制 `max-outstanding` 等本地订单上限而
执行的 eviction 速率。它是容量和 replay 状态诊断指标，不是 Exchange 订单
错误计数器。完整 ITCH 实测中被动撤单约 `30K/s`，但 replay errors 为 0。

判断订单是否正确，必须同时看：

```promql
crypto_exchange_itch_errors_total
crypto_exchange_sequencer_rejected_overload_total
crypto_exchange_sequencer_rejected_in_flight_total
crypto_exchange_sequencer_rejected_ingress_full_total
crypto_exchange_account_projection_errors_total
```

以及 replay 结束后：

```text
in_flight = 0
outbox_backlog_records = 0
kafka_dispatcher_cursor_lag = 0
account_projection_lag_seconds = 0
```

## 2. 一次完整 ITCH 实测的参考基线

2026-12-11 的完整 `S112825-v50.txt.gz` 实测：

| 项目 | 参考值 |
| --- | ---: |
| ITCH messages | 343,399,559 |
| replay commands | 244,885,633 |
| replay errors | 0 |
| overloads | 0 |
| 稳态 run-average | 约 349.5K commands/s |
| active cancel | 约 136K/s |
| passive cancel | 约 30K/s |
| final RSS | 约 3.39 GiB |
| final in-flight / outbox / Kafka lag | 0 / 0 / 0 |

这次运行用于校准本 dashboard 的正常量级；不同 ITCH 文件、速率目标和
`max-outstanding` 配置会改变绝对值。

## 3. Overview 面板

### 3.1 面板 1：Metrics Targets

类型：Stat

查询：

```promql
up{job=~"crypto-exchange.*"}
```

指标含义：

- `1`：Prometheus 最近一次抓取该目标成功。
- `0`：目标不可达、端口未监听、metrics endpoint 错误或抓取超时。
- 该查询会包含 `crypto-exchange`、`crypto-exchange-soak` 和
  `crypto-exchange-replayctl` 等以 `crypto-exchange` 开头的 job。
- `crypto-exchange-soak` 在 replay 完成并退出后变成 `0` 是预期行为。

判读：

- 运行中的 Exchange、replay 和 replay controller target 都应为 `1`。
- 这个面板只证明 metrics endpoint 可达，不能证明 WAL、账户、撮合或数据库正常。
- 其他面板出现 `No data` 时，先检查本面板。

### 3.2 面板 2：Soak Throughput and Errors

类型：Time series

查询：

```promql
sum(rate(crypto_exchange_itch_messages_total[1m]))
sum(rate(crypto_exchange_itch_errors_total[1m])) or vector(0)
sum(rate(crypto_exchange_itch_commands_total[1m]))
sum(rate(crypto_exchange_market_trades_total[1m]))
sum(rate(crypto_exchange_itch_command_attempts_total[1m])) or vector(0)
sum(rate(crypto_exchange_itch_overload_retries_total[1m])) or vector(0)
max(crypto_exchange_itch_command_rate) or vector(0)
max(crypto_exchange_itch_average_command_rate) or vector(0)
```

逐项含义：

| 图例 | 指标 | 含义 | 异常方向 |
| --- | --- | --- | --- |
| ITCH messages/s | `crypto_exchange_itch_messages_total` | ITCH reader 每秒消费的消息数 | 突然下降通常是下游背压或文件结束 |
| ITCH errors/s | `crypto_exchange_itch_errors_total` | 解码、命令构造或提交错误速率 | 任何持续增长都需要排查 |
| exchange commands/s | `crypto_exchange_itch_commands_total` | 向 Exchange 发出的命令速率 | 与 messages/s 的比值反映命令放大 |
| trades/s | `crypto_exchange_market_trades_total` | 撮合产生的 trade 速率 | ITCH replay 低成交不代表错误 |
| UDS attempts/s | `crypto_exchange_itch_command_attempts_total` | 包含重试前的 UDS 尝试速率 | 高于 commands/s 表示存在重试 |
| overload retries/s | `crypto_exchange_itch_overload_retries_total` | 下游 overload 后重试的速率 | 非零并持续表示 admission 压力 |
| AIMD target commands/s | `crypto_exchange_itch_command_rate` | replay 当前速率目标 | 固定速率测试中应接近设定值 |
| run-average commands/s | `crypto_exchange_itch_average_command_rate` | commands / replay elapsed，累计平均 | 报告中的 run-average 使用此值 |

判读：

- `commands/s` 可以高于 `messages/s`，因为一条 ITCH 消息可能产生多个命令，例如
  Execute 触发 IOC、Cancel 后补单、容量淘汰撤单。
- `messages/s` 很高但 `commands/s` 很低：可能在跳过 symbol、缺少 stock locate，
  或 replay 被下游队列反压。
- `ITCH errors/s > 0` 不是正常噪声；应查看 replay 的 `itch-replay.log` 和
  `status.jsonl`。
- `trades/s` 低不等于故障。NASDAQ replay 的主要操作是挂单、改单和撤单，
  只有可成交的 taker 才会产生成交。

### 3.3 面板 3：Submission Latency p99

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

单位：毫秒。

指标含义：

- `p99 submission`：端到端 ordered UDS batch 完成延迟的 p99。包含 rate limiter
  排队、UDS 往返、Exchange admission、WAL durability、matching、账户结算和响应。
- `p99 UDS attempt`：单次 UDS attempt 的 p99，不含 rate limiter 和部分排队时间。
- 两条线同时升高：Exchange 内部处理或下游持久化慢。
- 只有 submission 升高而 attempt 较低：主要是 replay 侧排队/限速造成了长尾。

判读建议：

- 完整 ITCH 实测中 p99 常见区间约 `53–350ms`，短时 tail 可以更高。
- 连续 3 个 30 秒窗口 `p99 submission > 600ms`：warning，检查队列和 in-flight。
- 连续 `p99 submission > 1s`，或 p99 超过基线 2 倍且 queue 持续增长：critical，
  应停止提高速率并定位瓶颈。
- p99 超过阈值只是“系统变慢/背压”的证据，不是订单错误的证明；错误证明仍以错误
  计数器、reconciliation 和 replay errors 为准。

### 3.4 面板 4：Matching State and Queues

类型：Time series

查询：

```promql
crypto_exchange_market_orders_active_total
crypto_exchange_itch_live_orders
crypto_exchange_sequencer_in_flight
crypto_exchange_sequencer_ingress_queue_depth
crypto_exchange_sequencer_ordering_queue_depth
crypto_exchange_itch_queue_depth
max(crypto_exchange_account_projection_lag)
```

| 图例 | 含义 | 健康判断 |
| --- | --- | --- |
| total active orders | 所有市场 orderbook 当前 resting orders 总数 | 随 ITCH 生命周期变化是正常的 |
| ITCH live orders | replay 本地认为仍存活的订单数 | 与 total active orders 不能长期严重偏离 |
| in flight | 已进入 admission 但尚未完成的命令数 | 应围绕 0 波动；持续增长表示完成速度不足 |
| ingress queue | 等待 admission 的 command 数 | 应快速回落 |
| ordering queue | 等待 WAL durability 的 batch 数 | 持续增长表示 WAL 慢于排序 |
| ITCH replay queue | replay worker 等待处理的消息数 | 高负载下可暂存；持续增长表示下游反压 |
| account projection watermark gap (cmd idx) | unifiedIndex - projectedIndex 的 command-index 差；不是记录数 | 短时波动正常；持续增长需结合 lag seconds |

`total active orders` 与 `ITCH live orders` 的长期偏差需要排查：
可能的来源包括 replay skipped 消息、订单被 eviction、cancel 失败、输入源不完整
或 replay 订单生命周期状态与 Exchange 状态不一致。

### 3.5 面板 5：Memory

类型：Time series

查询：

```promql
process_resident_memory_bytes{job=~"crypto-exchange.*"}
go_memory_used_bytes{job=~"crypto-exchange.*",go_memory_type="other"}
go_memory_used_bytes{job=~"crypto-exchange.*",go_memory_type="stack"}
go_memory_gc_goal_bytes{job=~"crypto-exchange.*"}
go_memory_limit_bytes{job=~"crypto-exchange.*"}
```

| 图例 | 含义 | 判读 |
| --- | --- | --- |
| RSS | 进程实际驻留物理内存 | 包含 Go heap、栈、runtime、mmap 和碎片 |
| Go other | runtime 统计的非栈内存 | 接近 GC goal 时 GC 更活跃 |
| Go stack | 当前 goroutine 栈内存 | 随市场数、worker 数和并发量变化 |
| GC goal | Go 下一次 GC 的目标 heap 大小 | 由堆增长和 GOGC 决定 |
| memory limit | Go runtime 的 `GOMEMLIMIT` | Exchange 当前配置为 4GiB |

判读：

- RSS 接近 `GOMEMLIMIT` 并不等同于 Go heap 达到限制；RSS 还包含 runtime 和
  非 Go 内存。
- RSS 持续上升但 Go other 稳定，可能是线程、mmap、arena 或碎片。
- Go other 接近 GC goal、GC CPU 上升时，应检查对象分配和高水位订单。
- 活跃订单增加时，orderbook、replay order map 和账户 state 增长是预期的。

### 3.6 面板 6：Goroutines and File Descriptors

类型：Time series

查询：

```promql
go_goroutine_count{job=~"crypto-exchange.*"}
process_open_fds{job=~"crypto-exchange.*"}
```

| 图例 | 含义 | 异常信号 |
| --- | --- | --- |
| goroutines | 当前存活 Go goroutine 数 | 流量回落后仍单调增长，可能泄漏 |
| open FDs | 当前打开文件描述符数 | 接近 systemd `LimitNOFILE` 或持续增长 |

全市场 Exchange 会为市场、shard、eventstream、outbox 和消费者启动常驻
goroutine，因此 goroutine 数随市场数增长是预期现象。

### 3.7 面板 7：Durability Progress

类型：Time series

查询：

```promql
crypto_exchange_wal_durable_index
crypto_exchange_wal_last_index
```

| 图例 | 含义 | 判读 |
| --- | --- | --- |
| durable WAL index | 已确认持久化的最新 WAL index | 应随命令持续前进 |
| latest WAL index | 已分配的最新 WAL index | 与 durable 的差值表示 durability lag |

健康状态下两条线应基本重合，允许短时有一个小差值。durable index 长期落后于
last index 表示 WAL fsync/write 跟不上。

### 3.8 面板 8：NASDAQ Market Coverage

类型：Stat

查询：

```promql
crypto_exchange_market_configured
crypto_exchange_market_active
crypto_exchange_market_orders_active_total
crypto_exchange_itch_live_orders
```

| 图例 | 含义 | 判读 |
| --- | --- | --- |
| configured markets | 启动时配置的全部市场数 | 应与 markets file 数量一致 |
| markets with resting orders | 当前有 resting order 的市场数 | 低于 configured 很常见 |
| total resting orders | 全部市场当前 resting order 数 | 与 live orders 比较 |
| ITCH logical live orders | replay 逻辑订单数 | 用于检查两边订单生命周期是否一致 |

### 3.9 面板 9：Top Active NASDAQ Markets

类型：Time series

查询：

```promql
topk(10, crypto_exchange_market_active_orders)
```

含义：当前 resting order 最多的 10 个已发布市场。

限制：

- 只有最活跃的 256 个非空市场带 `market` label，避免 Prometheus 基数过高。
- `active orders` 的聚合总数覆盖全部市场，`topk` 只看已发布序列。
- 可用于定位热门市场 worker、单市场深度和订单集中度。

### 3.10 面板 10：Unified Account and Projection Pressure

类型：Time series

查询：

```promql
rate(crypto_exchange_sequencer_sequenced_total[1m])
max(crypto_exchange_account_unified_command_index)
max(crypto_exchange_account_projection_lag)
max(crypto_exchange_account_snapshot_index)
sum(rate(crypto_exchange_account_projection_errors_total[1m])) or vector(0)
sum(rate(crypto_exchange_account_domain_errors_total[1m])) or vector(0)
max(crypto_exchange_account_projection_lag_seconds) or vector(0)
```

| 图例 | 含义 | 判读 |
| --- | --- | --- |
| unified commands/s | 获得全局顺序的账户命令速率 | 应与 throughput commands/s 接近 |
| unified command index | 账户统一状态机最新命令 index | 应单调增长 |
| projection watermark gap (cmd idx) | 投影 watermark 的命令索引差，不是记录数 | 只能看规模趋势，不能单独判定故障 |
| account snapshot index | snapshot 已覆盖的账户 index | 不应长期落后 unified index |
| projection errors/s | MySQL compact balance projection 错误 | 任意持续增长都应处理 |
| business rejections/s | 账户确定性业务拒绝 | 突增可能是余额或 replay 映射问题 |
| projection lag seconds | 最老未投影命令的等待时间 | **比绝对 lag 更能反映投影压力** |

建议阈值：

- `projection lag seconds > 1s` 连续 30 秒：warning；
- `projection errors/s > 0`：基础设施异常；
- `business rejections/s > 0` 突增：检查余额、reservation、订单生命周期和输入数据。

### 3.11 面板 11：NASDAQ Market Depth Coverage

类型：Time series

查询：

```promql
crypto_exchange_market_depth_bid_levels_total
crypto_exchange_market_depth_ask_levels_total
sum(crypto_exchange_market_active_orders)
```

| 图例 | 含义 | 判读 |
| --- | --- | --- |
| bid levels | 全部市场 bid price levels 总数 | 用于观察买盘深度 |
| ask levels | 全部市场 ask price levels 总数 | 用于观察卖盘深度 |
| published active orders | 只有已发布 `market` label 的订单求和 | 不是全市场总数 |

bid/ask levels 长期严重失衡可能来自 replay 数据偏斜、成交不完整、market 映射
错误，也可能只是输入文件本身只覆盖部分 symbol。

## 4. Submission Pipeline 面板

### 4.1 面板 13：Sequencer Admission and Rejections

类型：Time series

查询：

```promql
sum(rate(crypto_exchange_sequencer_accepted_total[1m])) or vector(0)
sum(rate(crypto_exchange_sequencer_sequenced_total[1m])) or vector(0)
sum(rate(crypto_exchange_sequencer_rejected_overload_total[1m])) or vector(0)
sum(rate(crypto_exchange_sequencer_rejected_in_flight_total[1m])) or vector(0)
sum(rate(crypto_exchange_sequencer_rejected_ingress_full_total[1m])) or vector(0)
```

| 图例 | 含义 | 健康判断 |
| --- | --- | --- |
| accepted/s | 通过 admission 的命令速率 | 应与 sequenced/s 接近 |
| sequenced/s | 获得权威顺序号的命令速率 | 应跟随 accepted |
| overload rejects/s | Sequencer 总容量保护拒绝 | 必须为 0 才是健康 |
| in-flight rejects/s | 达到最大 in-flight 限制的拒绝 | 增长表示下游完成慢 |
| ingress-full rejects/s | ingress ring 满导致的拒绝 | 增长表示入口速率过高或消费停顿 |

建议：

```text
accepted/s ≈ sequenced/s
all sequencer rejection rates = 0
```

任何 reject rate 持续增长都应停止提高 replay 速率并检查队列。

### 4.2 面板 14：Submission Latency Quantiles

类型：Time series

查询：

```promql
histogram_quantile(0.50, sum(rate(crypto_exchange_itch_batch_duration_seconds_bucket[5m])) by (le)) * 1000
histogram_quantile(0.95, sum(rate(crypto_exchange_itch_batch_duration_seconds_bucket[5m])) by (le)) * 1000
histogram_quantile(0.99, sum(rate(crypto_exchange_itch_batch_duration_seconds_bucket[5m])) by (le)) * 1000
histogram_quantile(0.99, sum(rate(crypto_exchange_itch_batch_attempt_duration_seconds_bucket[5m])) by (le)) * 1000
```

| 图例 | 含义 |
| --- | --- |
| p50 | 中位端到端提交延迟 |
| p95 | 95% 请求低于该延迟 |
| p99 | 99% 请求低于该延迟，关注长尾 |
| p99 UDS attempt | 单次 UDS attempt 的 p99，不含部分排队 |

p50 上升通常表示常态处理变慢；p99 远高于 p50 表示长尾/调度/锁等待。该面板
仍是 replay 客户端观测值，不是纯 matching engine 内部延迟。

### 4.3 面板 15：ITCH Command Pipeline

类型：Time series

查询：

```promql
sum(rate(crypto_exchange_itch_messages_total[1m])) or vector(0)
sum(rate(crypto_exchange_itch_commands_total[1m])) or vector(0)
sum(rate(crypto_exchange_itch_errors_total[1m])) or vector(0)
sum(rate(crypto_exchange_itch_command_attempts_total[1m])) or vector(0)
sum(rate(crypto_exchange_itch_overload_retries_total[1m])) or vector(0)
max(crypto_exchange_itch_command_rate) or vector(0)
max(crypto_exchange_itch_active_cancel_rate) or vector(0)
max(crypto_exchange_itch_passive_cancel_rate) or vector(0)
```

关键解释：

- `messages/s` 是 ITCH 输入侧速率。
- `commands/s` 是转换后的 Exchange 命令速率。
- `ITCH errors/s` 是 replay 端错误，任何非零持续增长都必须排查。
- `UDS attempts/s - commands/s` 近似反映重试/额外尝试。
- `overload retries/s` 是下游 overload 后重试，不应长期非零。
- `AIMD target commands/s` 是 rate controller 当前目标。
- `active cancel rate/s` 是 Cancel/Delete/Replace 主动撤单。
- `passive cancel rate/s` 是 replay 为限制未完成订单集合执行 eviction 的撤单。

被动撤单是**容量诊断指标**，不是错误指标。完整 ITCH 实测中约 30K/s 的
passive cancel 仍对应 replay errors=0。

## 5. Persistence and Process 面板

### 5.1 面板 17：WAL Throughput and Durability Lag

类型：Time series

查询：

```promql
sum(rate(crypto_exchange_wal_records_total[1m])) or vector(0)
sum(rate(crypto_exchange_wal_batches_total[1m])) or vector(0)
max(crypto_exchange_wal_last_index - crypto_exchange_wal_durable_index) or vector(0)
max(crypto_exchange_wal_durable_index - crypto_exchange_wal_base_index) or vector(0)
```

| 图例 | 含义 | 判读 |
| --- | --- | --- |
| WAL records/s | 每秒持久化的命令记录数 | 应与 command rate 大致匹配 |
| WAL batches/s | 每秒完成的 WAL 批次数 | records/batches 反映 group commit 摊薄 |
| durability lag records | last index - durable index | 应短时出现并快速回落 |
| retained WAL records | durable index - base index | snapshot/truncate 前持续增长是正常的 |

持续 durability lag 表示 WAL I/O 或 fsync 跟不上；retained WAL records 持续增长
要结合磁盘空间和 snapshot 策略看。

### 5.2 面板 18：Unified Account Errors and Lag

类型：Time series

查询：

```promql
sum(rate(crypto_exchange_account_domain_errors_total[1m])) or vector(0)
max(crypto_exchange_account_projection_lag) or vector(0)
max(crypto_exchange_account_projection_lag_seconds) or vector(0)
```

| 图例 | 含义 | 判读 |
| --- | --- | --- |
| domain errors/s | 账户业务拒绝速率 | 突增说明余额、reservation 或输入映射问题 |
| projection watermark gap (cmd idx) | compact projection 的命令索引 watermark 差 | 不是 dirty balance/未写入记录数 |
| projection lag seconds | 最老未投影命令年龄 | 超过 1s 持续 30s 应告警 |

domain error 不一定是代码缺陷，可能是余额不足、重复操作或外部数据不一致；
projection error 才是基础设施持久化异常。

### 5.3 面板 19：Process CPU, Threads and FDs

类型：Time series

查询：

```promql
sum(rate(process_cpu_seconds_total{job="crypto-exchange"}[1m])) or vector(0)
process_threads{job=~"crypto-exchange.*"}
process_open_fds{job=~"crypto-exchange.*"}
```

| 图例 | 含义 | 判读 |
| --- | --- | --- |
| exchange CPU cores | Exchange 平均 CPU 核数 | 低 CPU + 队列增长通常不是 CPU 瓶颈 |
| threads | 每个 Go 进程 OS 线程数 | 突然上升检查阻塞 syscall、cgo、调度 |
| open FDs | 每个进程打开 FD 数 | 接近 `LimitNOFILE` 或持续增长是风险 |

这个面板的 CPU 只统计 Exchange；threads 和 FDs 同时显示 exchange 和 replay。

## 6. Market Structure 面板

### 6.1 面板 21：NASDAQ Market Participation

类型：Stat

查询：

```promql
(crypto_exchange_market_active / crypto_exchange_market_configured) * 100
crypto_exchange_market_active
crypto_exchange_market_configured
count(crypto_exchange_market_active_orders > 0)
sum(crypto_exchange_market_orders_active_total) / sum(crypto_exchange_market_active)
```

| 图例 | 含义 |
| --- | --- |
| active coverage % | 有 resting order 的市场比例 |
| active markets | 当前活跃市场数 |
| published market series | 带 `market` label 的非空市场数，最大 256 |
| avg orders / active market | 活跃市场平均订单数 |

active coverage 低不一定异常，NASDAQ replay 在任意时刻通常只触及部分 symbol。
published market series 最大 256 是 buckets/cardinality 保护，不是全部市场数。

### 6.2 面板 22：Top Market Order Concentration

类型：Bar gauge

查询：

```promql
topk(12, crypto_exchange_market_active_orders)
```

含义：当前 resting orders 最多的 12 个已发布市场。

判读：

- 用于定位热门 symbol、market worker 热度和单市场深度集中。
- 只能看到有 `market` label 的最多 256 个市场。
- 某个市场远高于其它市场时，该 market 的 worker 更容易成为尾延迟来源。

### 6.3 面板 23：Top Market Depth Imbalance

类型：Bar gauge

查询：

```promql
topk(12, abs(crypto_exchange_market_depth_bid_levels - crypto_exchange_market_depth_ask_levels))
```

含义：bid price level 数与 ask price level 数差值最大的市场。

判读：

- 用于识别单边深度和 symbol 数据偏斜。
- 不能只看 imbalance 判断故障；必须结合成交、订单数和输入 replay 状态。
- 只覆盖有 `market` label 的已发布市场。

## 7. Backpressure and Failures 面板

### 7.1 面板 25：Queue Saturation and Backpressure

类型：Time series

查询：

```promql
crypto_exchange_sequencer_in_flight
crypto_exchange_sequencer_ingress_queue_depth
crypto_exchange_sequencer_ordering_queue_depth
crypto_exchange_itch_queue_depth
max(crypto_exchange_account_projection_lag)
max(crypto_exchange_account_projection_lag_seconds)
```

| 图例 | 含义 | 增长原因 |
| --- | --- | --- |
| sequencer in flight | admission 已接收但未完成 | 下游 finalize / WAL / matching 慢 |
| ingress queue | 等待 admission | 请求到达速率过高 |
| ordering queue | 等待 WAL durability | WAL/fsync 慢 |
| ITCH replay queue | 等待 worker 的 ITCH 消息 | replay 消费/提交能力不足 |
| projection watermark gap (cmd idx) | 命令索引 watermark 差 | 短时锯齿正常；持续增长才表示落后 |
| projection lag seconds | 最老积压年龄 | projection 等待时间长 |

健康运行应让这些队列围绕低水位波动，并在 replay 停止后回落到 0。

### 7.2 面板 26：Error Taxonomy

类型：Time series

查询：

```promql
sum(rate(crypto_exchange_sequencer_rejected_overload_total[1m])) or vector(0)
sum(rate(crypto_exchange_sequencer_rejected_in_flight_total[1m])) or vector(0)
sum(rate(crypto_exchange_sequencer_rejected_ingress_full_total[1m])) or vector(0)
sum(rate(crypto_exchange_account_domain_errors_total[1m])) or vector(0)
sum(rate(crypto_exchange_account_projection_errors_total[1m])) or vector(0)
sum(rate(crypto_exchange_itch_errors_total[1m])) or vector(0)
```

错误分类：

| 图例 | 类型 | 解释 |
| --- | --- | --- |
| sequencer overload/s | 容量拒绝 | Sequencer 总容量保护 |
| sequencer in-flight/s | 容量拒绝 | 达到并发窗口上限 |
| sequencer ingress-full/s | 容量拒绝 | ingress ring 满 |
| account business rejects/s | 业务拒绝 | 余额、reservation、幂等或输入映射 |
| account projection errors/s | 基础设施错误 | MySQL/compact projection 失败 |
| ITCH errors/s | replay 错误 | 解码、编码、UDS 提交或命令失败 |

健康硬门槛：

```text
sequencer overload = 0
sequencer in-flight reject = 0
sequencer ingress-full reject = 0
account projection errors = 0
ITCH errors = 0
```

`account business rejects` 不一定是代码错误，但出现持续增长时必须解释清楚。

### 7.3 面板 27：Submission Latency Overflow (>10s)

类型：Stat

查询：

```promql
1 -
max(rate(crypto_exchange_itch_batch_duration_seconds_bucket{le=~"10(\\.0)?"}[5m]))
/
max(rate(crypto_exchange_itch_batch_duration_seconds_bucket{le="+Inf"}[5m]))
or vector(0)
```

含义：最近 5 分钟 batch 样本中，真实耗时超过 10 秒的比例。

判读：

- `0`：所有样本都在 10 秒桶内。
- `> 0`：存在 >10 秒尾延迟。
- 显著大于 0：即使 histogram p99 因为 bucket 边界而看起来受限，也应该认为
  调度/队列已经严重异常。
- 当前 histogram 已扩展 15s、30s、60s、120s、300s bucket，但历史样本不会重新分桶。

### 7.4 面板 28：Unified Account Snapshot and Projection

类型：Time series

查询：

```promql
max(crypto_exchange_account_durable_index)
max(crypto_exchange_account_projection_index)
max(crypto_exchange_account_projection_lag)
max(crypto_exchange_account_snapshot_index)
sum(rate(crypto_exchange_account_projection_errors_total[1m])) or vector(0)
max(crypto_exchange_account_projection_lag_seconds) or vector(0)
```

含义：

- `durable index`：账户持久化命令水位。
- `compact projection index`：compact balance 投影水位。
- `projection lag`：两者之间的命令差额。
- `snapshot index`：账户 snapshot 已覆盖的水位。
- `projection errors/s`：投影错误速率。
- `projection lag seconds`：积压最老命令的年龄。

建议比较：

```text
durable index >= projection index >= snapshot index
projection errors/s = 0
projection lag 在短时间后回落
snapshot index 不应长期停止前进
```

### 7.5 面板 29：Sharded Outbox and Kafka Backlog

类型：Time series

查询：

```promql
sum(crypto_exchange_outbox_backlog_records) or vector(0)
sum(crypto_exchange_kafka_dispatcher_cursor_lag) or vector(0)
sum(rate(crypto_exchange_kafka_dispatcher_published_trades_total[1m])) or vector(0)
max(crypto_exchange_persistence_shards) or vector(0)
```

| 图例 | 含义 | 判读 |
| --- | --- | --- |
| outbox backlog records | 所有 shard 尚未确认的 outbox 记录 | 持续增长表示下游 dispatcher 慢 |
| Kafka cursor lag | Kafka named cursor 尚未发布的 trade 数 | 持续增长表示 Kafka publisher 慢 |
| Kafka trades/s | Kafka 已发布 trade 速率 | 应与 trade 生成速率大致匹配 |
| persistence shards | 当前 persistence shard 数 | 配置值，应稳定 |

健康状态：`outbox backlog` 和 `Kafka cursor lag` 低位波动，并在 replay 停止后
回落到 0。两者同时上升会导致 outbox 反压并最终阻塞 event-router/matching。

### 7.6 面板 30：Sharded Snapshot and Projection Watermarks

类型：Time series

查询：

```promql
max(crypto_exchange_snapshot_last_duration_seconds) or vector(0)
max(crypto_exchange_snapshot_wal_index) or vector(0)
max(crypto_exchange_account_projection_lag) or vector(0)
max(crypto_exchange_account_projection_lag_seconds) or vector(0)
```

含义：

- `snapshot duration s`：最近一次 shard snapshot 耗时。
- `snapshot WAL index`：snapshot 捕获的 WAL index 水位。
- `projection watermark gap (cmd idx)`：账户投影的命令索引 watermark 差，不是未写入记录数。
- `projection lag seconds`：最老未投影命令的年龄。

判读：

- snapshot duration 应明显低于 snapshot 周期，不应频繁接近超时。
- snapshot WAL index 应随流量推进；长期停滞表示 snapshot 失败或 shard 阻塞。
- projection lag 的主要判据是 seconds，而不是绝对 command 数。

## 8. Replay Control 面板

### 8.1 面板 32：Replay Controller

类型：Stat

查询：

```promql
up{job="crypto-exchange-replayctl"}
```

含义：

- `1`：Prometheus 能抓取 replay controller。
- `0`：controller 服务不可达或未启动。
- 控制页面：

```text
http://mowenhao.tailb3fb0f.ts.net:39092/
```

### 8.2 面板 33：Replay Runtime Units

类型：Stat

查询：

```promql
crypto_exchange_replay_control_unit_active{unit=~"crypto-exchange-itch.*"}
```

含义：

- `1`：对应 systemd unit active。
- `0`：unit inactive，或在 replay 完成、停止时进入 inactive。
- 当前 unit 包括 `crypto-exchange-itchreplay.service` 和
  `crypto-exchange-itch-observer.service`。

完整 ITCH replay 正常结束后，replay unit 从 `1` 变 `0` 是预期行为。

### 8.3 面板 34：Replay Actions

这是 Markdown 文本面板，不包含 Prometheus 时间序列。它提供：

```text
Open control
Start full replay
Stop replay
```

Start 会先归档旧 Exchange state，再启动完整 replay。Stop 会停止 replay 和
observer，但保留 Exchange 进程。

## 9. 推荐的告警和验收规则

### 9.1 硬错误门槛

任意持续增长都应停止测试：

```promql
increase(crypto_exchange_itch_errors_total[1m]) > 0
increase(crypto_exchange_sequencer_rejected_overload_total[1m]) > 0
increase(crypto_exchange_sequencer_rejected_in_flight_total[1m]) > 0
increase(crypto_exchange_sequencer_rejected_ingress_full_total[1m]) > 0
increase(crypto_exchange_account_projection_errors_total[1m]) > 0
```

### 9.2 稳定性 SLO

```promql
# 端到端提交 p99，单位转换为 ms
histogram_quantile(
  0.99,
  sum(rate(crypto_exchange_itch_batch_duration_seconds_bucket[5m])) by (le)
) * 1000
```

建议：

- warning：p99 > 600ms，连续 3 个 30 秒窗口；
- critical：p99 > 1s，或 p99 > 2x 基线且队列持续上升；
- 这些阈值表示系统正在落后/排队，不是订单错误的单独证明。

### 9.3 被动撤单的诊断阈值

被动撤单应看相对比例：

```promql
max(crypto_exchange_itch_passive_cancel_rate)
/
max(crypto_exchange_itch_active_cancel_rate + crypto_exchange_itch_passive_cancel_rate)
```

建议：

- 被动撤单比例 > 30%，或超过本次基线的 2 倍：检查 replay `max-outstanding`、
  worker order state 和输入分布；
- 单纯被动撤单升高不直接判定 Exchange 错误；
- 只有同时出现 p99 上升、queue 持续上涨或错误计数器增长时，才升级为故障。

### 9.4 replay 结束后的验收

完整 ITCH 文件结束后，确认：

```text
sequencer_in_flight = 0
outbox_backlog_records = 0
kafka_dispatcher_cursor_lag = 0
account_projection_lag_seconds = 0
sequencer rejection counters不变
ITCH errors_total不变
```

同时比较最终 `total active orders` 和 `ITCH live orders`，并检查 run directory
中的 `itch-replay.log`、`status.jsonl`、`summary.json` 和 `observer.jsonl`。

## 10. 快速排障顺序

### 吞吐下降

1. 面板 1：确认 targets 是否仍为 1。
2. 面板 2/15：确认 messages/s、commands/s、UDS attempts 和 errors。
3. 面板 25：确认哪个 queue 持续增长。
4. 面板 21/22：确认是否由少数 markets 热点造成。
5. 面板 19：确认 Exchange CPU 是否饱和。
6. 面板 17/18/29：确认 WAL、projection、outbox/Kafka 是否阻塞。

### p99 上升

1. 面板 14：判断 p50/p95/p99 是否同时上升。
2. 面板 3：比较端到端和 UDS attempt p99。
3. 面板 25：判断 replay queue、ingress、ordering、in-flight 哪个先增长。
4. 面板 17/18/29：检查 WAL、账户 projection 和 outbox/Kafka 反压。
5. 面板 5/19：检查 GC、RSS、CPU、线程和 FD。

### 订单状态偏差

1. 面板 8：比较 total resting orders 与 ITCH live orders。
2. 面板 26：检查 ITCH/sequencer/account 错误分类。
3. 面板 4/25：检查是否有积压导致状态尚未追平。
4. 面板 9/22/23：定位热点 market 和单边深度。
5. 查看 replay run directory 的 `observer-errors.log` 和 `status.jsonl`。

## 11. 限制

- Dashboard 只覆盖可观测指标，不直接证明订单簿状态与输入文件的逐笔一致性。
- 要证明线性一致性和订单正确性，仍需 Porcupine 检查、replay 状态对账和
  `total active orders` / `ITCH live orders` / trade reconciliation。
- `topk` 只展示已发布市场的前 N 项，不能当作全市场总量。
- 计数器 rate 在进程重启后会出现重置尖峰；先看 target 和进程启动时间。
- replay 完成退出后，`crypto-exchange-soak` target 变为 0、1m rate 指标逐步归零，
  这是正常生命周期，不是监控故障。

## 12. 相关文档

- [Grafana / NASDAQ replay agent guide](../agent-guides/grafana-nasdaq-replay.md)
- [NASDAQ multi-symbol architecture](../architecture/market-data/nasdaq-multisymbol.md)
- [Ordered batch ingest](../architecture/market-data/ordered-batch-ingest.md)
- [Submission latency p99 diagnosis](../architecture/market-data/submission-latency-p99-diagnosis.md)
- [Projection backpressure p99 diagnosis](../architecture/market-data/projection-backpressure-p99-diagnosis.md)
- [P2 soak remaining bottlenecks](../architecture/market-data/p2-soak-remaining-bottlenecks-diagnosis.md)
- [Sharded full persistence](../architecture/storage/sharded-full-persistence-design.md)
