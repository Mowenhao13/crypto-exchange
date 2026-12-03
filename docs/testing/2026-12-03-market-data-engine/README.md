# Market Data Engine V1 Test Report

## Scope

验证实时行情引擎 V1 的基础功能：

- 从撮合事件队列聚合盘口、最优价、成交统计和分钟 K 线。
- 按市场事件序号去重，过期事件不重复应用。
- 发布订阅采用非阻塞广播，慢订阅者丢消息但不阻塞其他订阅者。
- WebSocket 先发快照，再发增量。
- REST 快照接口和网关事件链路可用。

## Environment

- Date: 2026-12-03
- OS: Linux 7.0.0-28-generic, x86_64
- CPU: QEMU Virtual CPU, 32 logical processors
- Memory: 62 GiB total, 34 GiB available before tests
- Go: go1.26.11 linux/amd64
- Worktree: `~/projects/crypto-exchange-worktrees/market-data-engine`
- Branch: `feat/market-data-engine`

完整环境输出见 `environment.log`。压测数据来自共享虚拟机，绝对吞吐只适合本机前后版本对比。

## Commands

```bash
go test -race -v ./...
go vet ./...
go build ./...
go test -coverprofile=marketdata-cover.out -cover ./internal/marketdata
go test ./internal/marketdata -run '^$' \
  -bench '^BenchmarkAggregator(Trades|Depth)BySize$' \
  -benchmem -benchtime=1x -count=1
```

## Results

- Full race tests: PASS
- `go vet ./...`: PASS
- `go build ./...`: PASS
- Market-data statement coverage: 84.7%
- Full race run: 54.93s wall time, 180% average CPU, 243976 KiB max RSS
- Stress run: 1.37s wall time, 224% average CPU, 167688 KiB max RSS

### Throughput

| Workload | Events/levels | Throughput | Allocation |
|---|---:|---:|---:|
| Trade aggregation | 1,000 | 1,437,052 events/s | 177,224 B |
| Trade aggregation | 10,000 | 1,923,196 events/s | 1,566,280 B |
| Trade aggregation | 100,000 | 2,085,265 events/s | 15,458,888 B |
| Depth/index updates | 1,000 | 817,520 levels/s | 395,256 B |
| Depth/index updates | 10,000 | 849,255 levels/s | 3,445,400 B |
| Depth/index updates | 100,000 | 752,947 levels/s | 30,124,072 B |

100k trade aggregation allocates about 154.6 bytes and 2.34 allocations per event.
100k depth/index updates allocates about 301.2 bytes and 2.01 allocations per level.

## Bottlenecks Found

### 1. Best-price lookup was O(n) per event

第一版每次订单状态变化都遍历完整价格 map 计算 `bestBid/bestAsk`。100k 档位压测从正常耗时退化到约 85.8 秒，整体接近 O(n²)。

修复：

- 在市场中维护 `bestBid/bestAsk`。
- 新档位直接比较；只有当前最优档被删除时才重新扫描。
- 同一订单同价的数量变化直接应用差值，避免先删后加后触发最优价重算。

修复后同一 100k 档位场景约 0.133 秒，约 753k 档/秒。

### 2. Minute-candle eviction scanned the full candle map

CPU profile 显示 `trimCandlesLocked` 约占 34% CPU。K 线数量达到上限后，每笔成交都遍历 map 找最旧分钟。

修复：

- 增加有序 `candleStarts` 索引。
- 新分钟使用二分查找插入。
- 超限时直接删除有序索引队首。

修复后 100k 成交从约 0.83M events/s 提升到约 2.09M events/s。

### 3. Residual allocation pressure

当前每条 delta 会分配 ticker/trade 指针和少量切片。V1 在 100k 成交时约产生 15.5 MiB 分配，GC 能正常回收，没有观察到内存持续增长；高频生产版本应改为可复用消息对象、二进制编码和按订阅连接批量发送。

### 4. Snapshot sorting remains O(n log n)

盘口快照会对当前全部价格档排序后再截取 Top-N。压力日志中 100k 档位的最终快照约占 12.5% CPU。当前仅客户端请求快照时触发，不影响逐事件路径；后续应使用价格树/堆维护 Top-N，或缓存定时快照。

## GC And Memory

- 100k 成交场景由有限 K 线索引控制内存，不会随成交历史线性增长。
- 100k 盘口场景保留 100k 活动订单索引，约增加 30 MiB 分配，符合当前 map 索引模型。
- Stress profile 中 GC 在任务期间多次回收，最后存活堆约 20 MiB；没有崩溃或持续堆增长。
- 当前订单/盘口索引仍是单市场内存状态，后续需要加入最大档位保护、订阅连接限额和分片指标。

详细 GC 轨迹见 `stress-gc.log`，CPU/内存 profile 见 `profiles/`。

## Logs

- `race-tests.log`: 全量 Race Detector 测试。
- `race-resource-usage.log`: 全量测试 CPU、RSS 和 page fault。
- `marketdata-coverage.log`: 行情包覆盖率。
- `marketdata-coverage-functions.log`: 函数级覆盖率。
- `stress-benchmark.log`: 三档成交与盘口压测。
- `stress-resource-usage.log`: 压测资源占用。
- `stress-gc.log`: GC 轨迹和同等负载结果。
- `profiles/marketdata-cpu.pprof`: CPU profile。
- `profiles/marketdata-mem.pprof`: heap profile。
- `go-vet.log` / `build.log`: 静态检查与构建。

## Remaining Risks

- 行情状态尚未持久化历史 ticker/K 线，重启后只能从订单簿恢复盘口和内存内保留的成交。
- 广播消息仍是 JSON，且慢客户端只记录丢弃，不主动发送 resync 信号。
- 消费泵与持久化当前共享 goroutine；行情聚合变慢会反向影响 outbox。
- 多节点行情汇聚、跨节点序号和故障恢复不在 V1 范围内。
