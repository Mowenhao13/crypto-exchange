# Market Data Engine V2 Test Report

## Scope

V2 验证以下改动：

- 每个市场使用独立 `marketAggregator` 和 `RWMutex`，市场更新互不阻塞。
- 每个市场价格索引改为 Treap + map，Top-N 快照不再排序完整价格 map。
- 每个市场增加唯一 router，独占消费撮合事件 SPSC 队列。
- router 将同一事件 fan-out 到行情和 outbox 两个独立有界 SPSC 队列。
- 成交 ID 在 fan-out 前只分配一次。
- 下游队列使用可取消阻塞背压，不丢数据、不无界增长。

## Environment

- Date: 2026-12-03
- OS: Linux 7.0.0-28-generic, x86_64
- CPU: QEMU Virtual CPU, 32 logical processors
- Memory: 62 GiB total, 34 GiB available before tests
- Go: go1.26.11 linux/amd64
- Worktree: `~/projects/crypto-exchange-worktrees/market-data-engine-v2`
- Branch: `feat/market-data-engine-v2`

完整环境输出见 `environment.log`。当前环境是共享 QEMU 虚拟机，延迟和吞吐只适合本机前后版本对比。

## Commands

```bash
go test -race -v ./...
go test ./...
go vet ./...
go build ./...
go test -cover ./internal/eventstream ./internal/eventrouter ./internal/marketdata
go test ./internal/eventrouter -run '^$' \
  -bench '^BenchmarkRouterFanoutBySize$' \
  -benchmem -benchtime=1x -count=1
go test ./internal/marketdata -run '^$' \
  -bench '^BenchmarkAggregator(Trades|Depth)BySize$' \
  -benchmem -benchtime=1x -count=1
go test ./internal/marketdata -run '^$' \
  -bench '^BenchmarkAggregatorSnapshotTopN$' \
  -benchmem -benchtime=200ms -count=1
```

## Results

- Full race tests: PASS
- Full unit tests: PASS
- `go vet ./...`: PASS
- `go build ./...`: PASS
- Eventstream coverage: 66.7%
- Eventrouter coverage: 74.1%
- Market-data coverage: 87.8%
- Full race run: 51.48s wall time, 112% average CPU, 247388 KiB max RSS

### Router fan-out

| Events | Throughput | Market data p50/p99 | Outbox p50/p99 |
|---:|---:|---:|---:|
| 1,000 | 1,087,989 events/s | 438.9 / 694.7 us | 394.5 / 636.6 us |
| 10,000 | 1,455,132 events/s | 687.6 / 814.7 us | 690.4 / 854.0 us |
| 100,000 | 1,353,343 events/s | 736.0 / 1,104 us | 744.9 / 1,104 us |

100k router run allocated about 9.7 MiB including benchmark latency tracking and queue storage. The router itself does not drop events or grow unbounded.

### Aggregator

| Workload | Events/levels | Throughput | Allocation |
|---|---:|---:|---:|
| Trade aggregation | 1,000 | 1,698,225 events/s | 177,288 B |
| Trade aggregation | 10,000 | 1,744,615 events/s | 1,566,344 B |
| Trade aggregation | 100,000 | 1,890,295 events/s | 15,459,096 B |
| Depth/index updates | 1,000 | 759,314 levels/s | 430,344 B |
| Depth/index updates | 10,000 | 812,429 levels/s | 3,765,032 B |
| Depth/index updates | 100,000 | 778,799 levels/s | 33,355,256 B |

### Treap snapshot versus V1 map sorting

| Book size | Treap Top-100 | Legacy full-map sort | Speedup |
|---:|---:|---:|---:|
| 1,000 levels | 3.688 us | 227.142 us | 61.6x |
| 10,000 levels | 3.477 us | 2.838 ms | 816.2x |
| 100,000 levels | 3.452 us | 34.751 ms | 10,067x |

Treap snapshot remains approximately constant for Top-100 because it traverses only the best price nodes. It uses 3,584 B and 2 allocations for every book size. The legacy map sort reaches 1.6 MiB and 34.8 ms at 100k levels.

## Bottlenecks And Tradeoffs

### 1. Full price-map sorting removed

V1 的 `sortedLevels` 每次快照复制并排序全部价格。V2 的 `priceBook` 使用 map 做价格节点定位，使用 Treap 维护价格顺序，Top-N 只做有界中序遍历。

结果：

- 更新价格档位期望 `O(log P)`。
- Top-N 快照为 `O(height + N)`。
- 100k 档位快照从约 34.8 ms 降至约 3.45 us。

### 2. Treap increases per-level allocation

与 V1 纯 map 相比，Treap 每个价格节点增加左右指针、priority 和节点分配。100k 档位全量插入分配约从 V1 的 30.1 MiB 增加到 33.3 MiB，本次测量中的批量写入吞吐与 V1 接近，但快照读取获得数量级提升。

这是写路径少量成本换取高频读路径稳定低延迟的明确取舍。

### 3. Router fan-out is sequential

router 先写行情 SPSC，再写 outbox SPSC。两个队列的入队不是原子操作，因此某一瞬间可能存在一个下游领先。协议通过相同事件序号和相同 trade ID 验证两个下游最终消费同一有序序列。

任一队列满时 router 停止读取上游，背压会传播到撮合核心。V2 没有静默丢弃。

### 4. Per-market locks remove cross-market head-of-line blocking

聚合器 registry 使用 `sync.Map`，热路径状态更新只获取所属市场 `RWMutex`。新增测试会在 ETH 市场写锁被持有时更新 BTC，验证两个市场不会互相阻塞。

### 5. Snapshot interval contaminated WAL tests

Rebase 后全量 race 暴露出既有测试时序问题：所有网关测试默认使用 10ms 快照周期，WAL 检查有时会在快照截断后执行，出现 `placed command not found in WAL`。

修复：

- 普通 WAL/恢复测试默认使用 1h 快照周期。
- 明确验证快照截断的两个测试显式传入 10ms。
- 相关三个测试在 Race Detector 下连续运行 10 次通过，随后全量 race 通过。

## GC And Memory

- Full race max RSS: 247388 KiB。
- Router benchmark max RSS: 95436 KiB。
- Aggregator benchmark max RSS: 167896 KiB。
- Snapshot benchmark max RSS: 46692 KiB。
- Router and aggregator GC 轨迹均完成多轮回收，没有崩溃、持续堆增长或 swap。
- 100k 活动盘口保留 100k 订单索引和价格节点，约 33.3 MiB 分配，符合当前单市场全量内存模型。

详细数据见 `router-gc.log`、`aggregator-gc.log` 和 `profiles/`。

## Linearization And Ordering

- SPSC 入队线性化点：发布 ring tail。
- SPSC 出队线性化点：推进 ring head。
- 每个市场 router 是撮合事件队列唯一消费者。
- router 对每笔成交只调用一次交付 ID 分配。
- 每个下游队列只有一个消费者，下游内部保持 FIFO。
- 测试验证两个下游收到相同的 1..N 事件序列。
- 跨两个下游队列不定义一个同时入队的全局线性化点。

Porcupine 范围：

- 底层 `spsc.Ring` 继续由现有并发 push/pop 历史检查覆盖。
- V2 `eventstream.Queue` 验证 FIFO、容量、阻塞唤醒和取消。
- Router 验证双下游顺序一致性与 trade ID 单次分配。

## Logs

- `race-tests.log`: 全量 Race Detector。
- `race-resource-usage.log`: 全量测试 CPU、RSS、page fault。
- `router-benchmark.log`: router 吞吐和 p50/p99。
- `router-resource-usage.log`: router benchmark 资源占用。
- `aggregator-benchmark.log`: 1k/10k/100k 成交与盘口。
- `snapshot-benchmark.log`: Treap 与旧 map 排序对比。
- `router-gc.log` / `aggregator-gc.log`: GC 轨迹。
- `profiles/`: CPU、heap、CPU top 和 heap top。
- `all-tests.log`、`go-vet.log`、`build.log`: 完整回归与静态检查。

## Remaining Risks

- 两个下游 SPSC 满时都会对 router 造成背压，尚不支持某个下游独立降级。
- JSON/WebSocket 广播仍是主要序列化与分配成本来源。
- ticker 高低价和成交量尚未实现严格滚动 24 小时窗口。
- 历史行情和 K 线尚未持久化。
- 跨节点 router、行情汇聚和分布式序号不在 V2 范围内。
