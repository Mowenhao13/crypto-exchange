# P2 8 小时残余瓶颈修复验证

## 运行

```text
run directory:
/var/lib/crypto-exchange/nasdaq-multisymbol-soak/runs/20261209T093845Z

database:
crypto_exchange_p2_residual_fix

build:
df1b95c+p2-residual-fixes-20261209
```

修复提交：

```text
553bb6f perf(account): bound settlement history and snapshot stalls
2694ac8 fix(mysql): recycle idle connections and retry invalid sessions
1ff6de8 fix(replay): bound orders fair lanes and request lifetimes
df1b95c fix(replay): finalize cleanup summaries and lane state
```

## 修复内容

- `SettleTrades` 改为局部两阶段预校验，不再调用全库 `snapshotLocked()`。
- `tradeSettlements`、`settlements`、`operations` 使用默认 131,072 条的 FIFO
  有界幂等窗口。
- snapshot 状态导出不再排序；snapshot 文件写盘完成后才设置 projection barrier。
- MySQL 空闲连接 2 分钟回收，读写超时 30 秒，invalid connection / bad conn
  自动换新连接重试。
- `max-outstanding` 恢复真实总量语义：1023 lanes / 32768 单时每 lane 32 单。
- 新增单市场挂单上限 16，热门市场达到上限后只淘汰自身。
- UDS v3 传播客户端剩余 deadline，避免客户端超时后服务端继续无限落单。
- 超过 replay duration 时仍执行 cleanup；先丢弃未处理输入 backlog，再撤掉全部
  live orders。
- 展开后的 Exchange command 按 128 条封顶切批，避免大包阻塞 weighted semaphore。

## 前 5 分钟结果

```text
sequencer accepted       3541.0 cmd/s
batch p50                   0.0154 s
batch p95                   0.6067 s
batch p99                   0.9432 s
>10 s overflow ratio             0

exchange active orders        31229
ITCH client live orders       30891
top market active orders         16
active markets                 7200

account average batch         1.76 ms
projection lag                 1037
projection errors                 0
replay errors                     0
failed account batches            0
```

对比 8 小时旧窗口末段：

```text
old throughput      423 cmd/s
old batch p99       4154 ms
old active orders   511825
old top market       499
```

## SettleTrades Benchmark

50 万活跃 reservation 背景：

```text
BenchmarkMemoryStoreSettleTrades/reservations-0
  10073 ns/op   1054 B/op   3 allocs/op

BenchmarkMemoryStoreSettleTrades/reservations-500000
   6668 ns/op    519 B/op   2 allocs/op
```

耗时和分配不再随 reservation 总量增长。

## CPU / Heap Profile

profile 抓取于 `17:42:06 CST`，运行约 5 分钟：

```text
app-cpu.pprof
app-heap.pprof
```

10 秒 CPU profile 总样本 `7.74s`。旧窗口中占比 93% 的
`MemoryStore.SettleTrades -> snapshotLocked` 和 GC assist 主热点已经消失。

Heap `alloc_space` 当前累计约 `5.0GB`，头部分配源为：

```text
database/sql.driverArgsConnLocked
Exchange.AppendBatch
private data projector
MySQL account projection
```

不再出现旧窗口累计 `5.92TB` 的 `snapshotLocked` 分配。

## 待完成回归

新 8 小时窗口正在运行。需要重点确认：

- 30 分钟 snapshot 后 account WAL 可以成功截断；
- 8 小时结束时 `summary.json` 中 live orders 已清场；
- 吞吐不会随运行时长退化；
- top market active orders 保持不超过 16。
