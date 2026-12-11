# Static NASDAQ Replay Partitions

状态：已实现

日期：2026-12-09

## 1. 范围

本方案重构 NASDAQ ITCH replay 的入口和分派路径：

```text
ITCH file reader (single producer)
  -> immutable StockLocate -> Partition route
  -> one bounded SPSC ring per partition
  -> one CPU-pinned consumer goroutine per partition
  -> one independent UDS client and command limiter per partition
  -> Exchange ingest
```

目标是把 replay 侧从 `1023` 个逻辑 lane 加动态 worker pool，改为与可用物理
CPU 数量对齐的少量长期分区。同股消息保持严格 FIFO；不同分区不再共享执行
worker、命令 limiter 或数据队列。

## 2. 静态分区计划

计划生成器：

```text
cmd/itchpartitions
internal/replay/partition
```

生成步骤：

1. 顺序扫描目标 ITCH 文件。
2. 按 `StockLocate` 统计总消息数和峰值 1 秒消息数。
3. 以峰值 1 秒消息数为主权重，总消息数为次权重。
4. 最大的 `N` 只股票分别进入 `N` 个不同分区，形成热股隔离。
5. 剩余股票按 LPT（Longest Processing Time first）装入当前权重最低的分区。
6. 输出不可变的 `partition-plan.json`。

分区数默认等于进程可用 CPU 数。为了增加每个 CPU 的在途 UDS 批次，计划也可
显式允许 CPU lane oversubscription：

```text
1 CPU = 1..4 ordered partitions = 1 ordered consumer per partition
```

每个 partition 仍由一个 consumer 和一条 SPSC ring 负责，同股顺序不因 oversubscription
改变。计划在盘中不迁移。成交量分布变化后，只允许在盘后或下一轮 replay
开始前重新扫描并替换计划。

生成命令：

```bash
crypto-exchange-itchpartitions \
  -source /var/lib/crypto-exchange/market-data/nasdaq/itch/2025-11-28/S112825-v50.txt.gz \
  -partitions 32 \
  -output /var/lib/crypto-exchange/nasdaq-multisymbol-soak/partition-plan.json
```

安装脚本仅在计划缺失或 `ITCH_REBUILD_PARTITION_PLAN=true` 时重建：

```text
deploy/soak/install.sh
```

## 3. 顺序与并发不变量

### 同股顺序

- source reader 是唯一 producer，并按文件顺序读取消息。
- `StockLocate -> Partition` 在进程生命周期内不可变。
- 每个分区只有一个 consumer。
- 每个分区数据面使用单生产者、单消费者有界 ring buffer。
- 同一分区的消息按入队顺序形成 batch，命令生成、UDS 提交和本地 live-order
  状态更新均保持该顺序。

因此同一股票不会在 replay 侧被两个 worker 并发处理。

### 跨分区并发

- 每个分区有独立 ring、独立 goroutine、独立 weighted semaphore 和独立 UDS
  连接。
- source 只在单个 ring 满时执行背压，不等待其他分区完成撮合。
- AAPL 分区阻塞时，MSFT 分区仍可独立提交命令。

该并发由集成测试覆盖：测试先阻塞 AAPL 的 UDS append，再确认 MSFT 命令已经
到达服务端。

## 4. CPU 绑定

Linux 运行路径执行：

```text
runtime.LockOSThread()
sched_setaffinity(one planned CPU)
```

worker 退出时恢复线程原始 affinity，再解除 OS thread 锁定。计划中的 CPU 必须
属于当前进程允许的 affinity set，任何越界配置都会在启动前失败。

代码级 affinity 只保证“一个分区线程只能运行在指定 CPU”。如果要求操作系统级
硬隔离，还需要在宿主或 systemd 上配置 `isolcpus`、cpuset 或等价机制；仅靠
`sched_setaffinity` 不等于独占整颗 CPU。

## 5. 队列和指标

分区模式复用：

```text
internal/eventstream/Queue
internal/ringbuffer/spsc
```

ring 容量为 `queue-depth / partition-count`，并向上取整到 2 的幂。channel 只
负责唤醒和 context cancellation，消息不经过 channel。

分区模式下：

```text
crypto.exchange.itch.queue.depth
crypto.exchange.itch.pool.queued
crypto.exchange.itch.pool.pending
```

均为所有分区 SPSC ring 当前长度之和。`pool.workers` 和 `pool.capacity` 等于
静态分区数。

`-max-inflight-commands` 在分区模式下是“每分区”额度。当前高吞吐 profile
使用 `16384`，以允许大 batch（2048/3072）避免 Little's Law 的固定窗口瓶颈；
实际 lane 数由 partition plan 决定。单用户 64-lane 测试约达到 329K
run-average；32-lane 约达到 321K，且 RSS/尾延迟更低，是更保守的部署选择。

## 6. 运行配置

systemd 入口：

```text
deploy/systemd/crypto-exchange-itchreplay.service
```

关键参数：

```text
-partition-plan .../partition-plan.json
-pin-cpus
-queue-depth 262144
-batch-size 2048
-max-batch-commands 2048
-max-inflight-commands 16384
-max-outstanding 65536
-max-outstanding-per-worker 65536
-max-outstanding-per-market 32768
```

市场挂单上限按计划内的峰值 1 秒消息量分档：

```text
tier       minimum peak messages/s   live-order limit
ultra-hot                    100000              32768
active                        10000               4096
normal                         1000                256
cold                              0                 64
```

阈值和额度都可分别通过 `-ultra-hot-peak-messages`、
`-active-market-peak-messages`、`-normal-market-peak-messages` 以及对应的
`-max-outstanding-*-market` 参数控制。全局 `-max-outstanding=65536` 是进程级
上限；`-max-outstanding-per-worker=65536` 允许单个热点分区暂时使用更多额度，
而不是被 `65536 / 32 = 2048` 错误封顶。

未提供 `-partition-plan` 时，仍保留旧的 `-workers` 加 agilePool 模式用于兼容
小规模测试和回退。

## 7. Exchange 边界

本轮只完成 replay 入口、有序分派和并发提交。当前 Exchange 进程仍使用一个
全局 Sequencer、一个全局 command WAL 和 WAL-before-apply 屏障：

```text
all UDS commands -> global sequencer ingress -> global WAL -> per-market apply
```

因此当前实现可以验证 replay 分区不会互相串行等待，但不能宣称完整撮合路径已经
消除全局 Sequencer。若要把“无全局序列化”扩展到 Exchange 核心，还需要按同一
静态计划拆分 ingress、WAL、recovery 和 snapshot ownership，并单独验证跨分区
恢复与线性一致性。

## 8. 验证

测试记录：

```text
docs/testing/2026-12-09-replay-partitioning/
```

覆盖内容：

- 峰值 1 秒扫描与静态计划校验；
- 热股分配到不同分区、冷股 LPT 聚合；
- 每个 `StockLocate` 只映射一次；
- 同一股票连续消息固定到同一分区；
- 阻塞一个分区不阻止其他分区提交；
- 同股 Add/Add/Delete 命令顺序；
- Linux CPU affinity 设置和恢复；
- SPSC FIFO、deadline 消费和 race detector。
