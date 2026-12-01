# Limit/Market Order Design Test Record

日期：2026-12-01 至 2026-12-02
分支：`feat/limit-market-order-design`
环境：Linux amd64，Go 1.26.11，32 vCPU，QEMU Virtual CPU

## 1. 验证范围

本轮验证以下语义：

- 限价单穿价后剩余数量挂单。
- 限价 IOC 在部分成交后不挂单，终态为 `EXPIRED/IOC_EXPIRED`。
- 市价单盘口不足时部分成交，剩余终态为 `EXPIRED/DEPTH_EXHAUSTED`。
- 市价买单超过保护价时停止穿档，终态为
  `EXPIRED/PROTECTION_TRIGGERED`。
- 市价卖单低于保护价时停止穿档。
- 市价单部分成交后只扣实际成交金额，剩余 reservation 释放。
- command、outbox、snapshot 对新增订单字段和新状态进行持久化。
- 撮合和撤单事件使用命令携带的确定性时间。
- quote quantity 市价买单、limit FOK、price tick 和 base lot。
- 完整生命周期 WAL replay determinism。
- Porcupine 并发 place/cancel 历史和 TLA+ 生命周期模型。

## 2. 结果

| 检查 | 结果 | 日志 |
| --- | --- | --- |
| Build | PASS | `build-final.log`、`phase34-build-final.log` |
| Go Vet | PASS | `go-vet-final.log`、`phase34-go-vet-final.log` |
| 全量单元/集成测试 | PASS | `all-tests-post-fix.log`、`all-tests-count1.log`、`phase34-all-tests-final.log` |
| Race Detector | PASS | `race-tests-final.log`、`phase34-race-tests-final.log` |
| 市价部分成交聚焦测试 | PASS | `focused-market-tests.log` |
| 确定性时间测试 | PASS | `all-tests-post-fix.log` |
| v1 command/outbox/snapshot 兼容测试 | PASS | `persistence-compat-tests.log` |
| Phase 3 核心与 Gateway 测试 | PASS | `phase3-core-tests.log`、`phase3-gateway-tests.log` |
| WAL replay determinism | PASS | `replay-determinism-test.log` |
| Porcupine linearizability | PASS | `porcupine-test.log` |
| TLA+ / TLC | PASS | `tla-tlc.log` |

Race Detector 命令：

```sh
go test -race ./...
```

全仓库无竞态报告。部分完整测试耗时：

- Gateway HTTP：19.972s
- User：cached
- Engine：1.905s

## 3. DTO 与内存布局

`event-dto-size.log` 记录：

```text
Order=120B
OrderSnapshot=64B
Event=264B
TradeEvent=160B
OrderStateEvent=72B
```

和上一版 256B Event 预算相比，新增数量和生命周期字段使事件包增长 8B。
当前测试预算调整为 272B。编码后的单个订单快照从 42B 增至 62B，因此包含两个
订单快照的 trade payload 增加 40B。

## 4. Engine Benchmark

命令：

```sh
GOMAXPROCS=8 go test ./internal/engine \
  -run '^$' \
  -bench 'BenchmarkOrderbookSnapshotAndRestore|BenchmarkOrderbookPriceLevelIndex/levels-1000$' \
  -benchmem \
  -benchtime=500ms \
  -count=3
```

主要结果：

| Benchmark | 延迟 | 内存 | 分配 |
| --- | --- | --- | --- |
| PriceLevelIndex levels=1000 | 917.2-930.1 ns/op | 192 B/op | 2 allocs/op |
| Snapshot 2000 orders | 100.7-102.5 us/op | 139,584 B/op | 114 allocs/op |
| Restore 2000 orders | 530.1-539.8 us/op | 415,691 B/op | 2,153 allocs/op |

Phase 3 前同配置 levels=1000 为 865.5-867.9 ns/op。新增 tick/lot 校验后回退到
917.2-930.1 ns/op，约 6%-7%。CPU profile 中 `alignedToStep` 占约 3.94%，
`math.Round` 占约 1.31%，其余是正常运行波动和 treap 热点。

已尝试把 tick/lot 倒数缓存在 `MarketRules` 中，用乘法替代每单除法；复测仍在
917-930 ns/op 区间，说明主要成本来自对齐判定本身和新增分支，而不是除法。

与 `2026-12-01-immutable-event-dto` 的 levels=1000 基线相比：

- 当前延迟为约 917-930 ns/op，旧日志为约 1049 ns/op。
- 分配从 160 B/op 增至 192 B/op。

延迟数据不能直接比较，因为本轮使用 `GOMAXPROCS=8`，旧日志使用 32 P，且
QEMU 调度噪声较大。分配字节数增加是确定的，主要来自 `Order` 从旧布局增长到
120B，以及新增字段参与快照和事件编码。

和 WAL/outbox 阶段快照基线相比：

- Snapshot 从 126,784 B/op 增至 139,584 B/op。
- Restore 从 351,673 B/op 增至 415,675 B/op。

原因：

1. 每个持久化订单快照增加 20B。
2. `OrderSnapshot` 增至 64B，slice 和值拷贝成本随之上升。
3. 快照恢复需要初始化更多字段并做数量不变量校验。

## 5. CPU Profile

命令：

```sh
GODEBUG=gctrace=1 /usr/bin/time -v go test ./internal/engine \
  -run '^$' \
  -bench 'BenchmarkOrderbookPriceLevelIndex/levels-1000$' \
  -benchtime=2s \
  -cpuprofile profiles/phase34-orderbook-cpu.pprof \
  -memprofile profiles/phase34-orderbook-mem.pprof
```

结果：

- 2,528,907 iterations
- 942.5 ns/op
- 192 B/op
- 2 allocs/op
- CPU profile 总采样 3.81s

CPU 热点：

| 符号 | Flat | Cumulative | 分析 |
| --- | --- | --- | --- |
| `insertLevel` | 11.29% | 12.86% | 价格 treap 插入 |
| `PlaceLimitOrder` | 3.67% | 48.56% | 下单主路径 |
| `removeLevel` | 6.82% | 11.81% | 空档位删除 |
| `mergeLevels` | 4.20% | 4.20% | treap 删除后的子树合并 |
| `alignedToStep` | 1.31% | 3.94% | tick/lot 对齐校验 |
| `math.Round` | 1.31% | 1.31% | 对齐与向下取整 |

该 benchmark 每轮都执行 cancel + new order。热点包含 treap 删除和插入，不代表
单纯撮合一个已存在订单的成本。

索引负担结论：

- levels=1000 时 O(log L) treap 仍是主要 CPU 组成。
- 后续可缓存 best limit pointer，把 best price 查询从 O(log L) 降为 O(1)。
- 固定档位集合下可评估 B-tree 或基于 tick 的数组索引。

## 6. Memory 与 GC

CPU profile 同次运行使用 `/usr/bin/time -v` 和 `GODEBUG=gctrace=1`：

- Maximum RSS：96,864 KiB
- Major page faults：4
- Minor page faults：37,684
- Swaps：0
- GC 次数：305
- 大多 GC 周期 CPU 占比约 1%
- GC 后 heap 大约稳定在 1-4 MiB
- 无崩溃、无 OOM、无 swap

Allocation profile：

- `NewOrderWithSpec`：430.55 MiB，64.96%
- `NewLimit`：225.01 MiB，33.95%

这两个热点来自 benchmark 每轮重新创建订单和价格档位。当前 benchmark 故意包含
构造开销，所以不能把它解释为撮合核心稳态零分配失败。

本轮未进行长时间内存碎片 soak。当前结果只能说明短时 profile 下 GC 和 RSS 稳定，
不能证明数小时运行后没有 span 碎片或 RSS 缓慢增长。该项仍需独立长稳压测。

## 7. Outbox Benchmark

命令：

```sh
GOMAXPROCS=8 go test ./internal/persistence/outbox \
  -run '^$' \
  -bench 'BenchmarkOutbox(AppendBatch|ReadAfter)' \
  -benchmem \
  -benchtime=500ms \
  -count=3
```

| Benchmark | 延迟 | 内存 | 分配 |
| --- | --- | --- | --- |
| AppendBatch batch=1 | 640.4-678.0 us/op | 392 B/op | 3 |
| AppendBatch batch=64 | 1.08-1.29 ms/op | 28,690 B/op | 131 |
| ReadAfter 64 records | 130.1-132.9 us/op | 56,973-57,009 B/op | 436 |

相比旧版 batch=1 的 328 B/op，当前增加约 19.5%。主要原因是每笔 trade 编码包含
两个更大的订单快照。ReadAfter 分配次数从 401 增至 436，还需要后续通过复用解码
缓冲、减少 slice 扩容和批量拷贝继续优化。

## 8. 当前瓶颈与风险

1. `Order` 当前为 120B，热路径 cache footprint 比旧版更大。
2. 事件包为 264B，channel 满载时相同容量可容纳的业务事件更少。
3. 订单快照从 42B 增至 62B，outbox 写放大和读放大明显增加。
4. command、outbox 和 snapshot 均升级到 v2；需要保留 v1 升级测试和发布迁移说明。
5. 当前基准包含订单构造，尚未单独测 pure matching 的 p99/p999。
6. 价格和数量仍未迁移到整数最小单位，tick/lot 校验使用 `float64`。
7. 短时 GC 稳定，不代表长时间运行无内存碎片。

Phase 4 补充：

- Porcupine 并发历史检查通过，覆盖同一订单并发重复 place/cancel。
- WAL 原始执行与重放得到的订单簿快照和事件序列完全一致。
- TLC 2.19 检查 2 个订单、最大数量 3 的模型：
  2,176 states generated，625 distinct states，未发现错误。
- TLC 首次运行在全部订单进入终态后报告 deadlock；模型补充终态 stutter 后复跑通过。
- TLC 属于有界模型检查，不是无界定理证明。

测试过程中还修复了一个活动订单索引问题：maker 订单被后续订单完全成交后，
Gateway 原先不会从用户活动订单索引中删除，现在会随 Filled trade 同步清理。

## 9. 产物

- `profile-run.log`
- `benchmark.log`
- `outbox-benchmark.log`
- `event-dto-size.log`
- `profiles/orderbook-cpu.pprof`
- `profiles/orderbook-mem.pprof`
- `profiles/orderbook-cpu-top.txt`
- `profiles/orderbook-mem-top.txt`
- `profiles/orderbook-mem-inuse-top.txt`
- `phase34-benchmark.log`
- `phase34-benchmark-optimized.log`
- `phase34-event-dto-size.log`
- `phase34-profile-run.log`
- `phase34-race-tests-final.log`
- `phase34-all-tests-final.log`
- `profiles/phase34-orderbook-cpu.pprof`
- `profiles/phase34-orderbook-mem.pprof`
- `profiles/phase34-orderbook-cpu-top.txt`
- `profiles/phase34-orderbook-mem-top.txt`
- `porcupine-test.log`
- `replay-determinism-test.log`
- `tla-tlc.log`
