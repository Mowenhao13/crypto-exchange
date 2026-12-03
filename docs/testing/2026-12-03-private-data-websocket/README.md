# Private Data WebSocket Test Report

## Scope

本次验证覆盖：

- 认证后的用户级私有 WebSocket：`GET /ws/private`
- 订单状态、双方成交回报、余额快照、提现状态推送
- topic 过滤与 API key 权限检查
- Hub 用户隔离、并发序号、慢消费者断开
- Event Router 新增 private-data 第三下游后的顺序和性能

## Environment

- Date: 2026-12-03
- OS: Linux 7.0.0-28-generic, x86_64
- CPU: QEMU Virtual CPU, 32 logical processors
- Memory: 62 GiB total, 37 GiB available before tests
- Go: go1.26.11 linux/amd64
- Worktree: `/home/halllo-max/.codex/worktrees/private-websocket-stream/crypto-exchange`
- Branch: `feat/private-data-websocket`

完整环境输出见 `logs/go-version.log`、`logs/uname.log`、`logs/lscpu.log` 和
`logs/free-before.log`。

## Commands

```bash
go vet ./...
go build ./...
go test -cover ./internal/privatedata ./internal/eventrouter \
  ./internal/clearing ./internal/gateway/http
go test -race -count=1 -v ./...

go test ./internal/privatedata -run '^$' \
  -bench '^BenchmarkHubPublishOrder$' \
  -benchmem -benchtime=100000x -count=1 \
  -cpuprofile profiles/private-hub-cpu.pprof \
  -memprofile profiles/private-hub-heap.pprof

go test ./internal/eventrouter -run '^$' \
  -bench '^BenchmarkRouterFanoutBySize$/^10000_events$' \
  -benchmem -benchtime=1x -count=1 \
  -cpuprofile profiles/router-fanout-cpu.pprof \
  -memprofile profiles/router-fanout-heap.pprof
```

## Results

- Full Race Detector: PASS
- `go vet ./...`: PASS
- `go build ./...`: PASS
- Data races: 0
- Test cases passed: 248
- Full race wall time: 61.80 s
- Full race average CPU: 215%
- Full race max RSS: 244160 KiB
- Swap in use: 8.7 MiB, no test-time swap growth

Coverage:

| Package | Coverage |
|---|---:|
| `internal/privatedata` | 72.4% |
| `internal/eventrouter` | 72.4% |
| `internal/clearing` | 54.5% |
| `internal/gateway/http` | 61.1% |

## Throughput And Latency

### Private Hub

100,000 published order updates over one active user subscription:

| Metric | Result |
|---|---:|
| Latency | 493.5 ns/op |
| Throughput | about 2.03 million publishes/s |
| Allocation | 176 B/op |
| Allocations | 1 alloc/op |
| Benchmark max RSS | 36604 KiB |

The benchmark includes message construction, per-user sequence assignment, map
lookup, bounded channel enqueue, and counter updates. It does not include JSON
serialization or network I/O.

### Event Router

10,000 events with three independent downstream queues:

| Downstream | p50 | p99 |
|---|---:|---:|
| Market data | 1062 us | 1273 us |
| Outbox | 1055 us | 1262 us |
| Private data | 1049 us | 1262 us |

- Throughput: 946,123 events/s
- Time per 10,000-event run: 19.50 ms
- Allocation: 2,381,600 B/op, 73 allocs/op
- Benchmark max RSS: 23904 KiB

Existing V2 records report about 1.46 million events/s and about 688 us p50 for
two downstream queues. Adding the third non-atomic fan-out queue reduced this
benchmark's observed throughput by about 35% and raised p50 by about 54%. This is
expected queue cost, but it confirms that router fan-out is still a hot path.

## Bottlenecks And Tradeoffs

### 1. Router third fan-out

market-data、outbox、private-data 使用三个独立 SPSC 队列。三者不共享单一入队
线性化点；单个下游内部保持 FIFO，队列满时阻塞 router 并向撮合核心传播背压。
新增下游没有静默丢数据，但增加了每事件的 enqueue 和唤醒成本。

### 2. Per-user Hub locking

Hub 使用注册表 `RWMutex` 和每用户独立状态锁。不同用户发布不共享长临界区，
同一用户仍由单锁分配连续序号。单用户热路径在共享 QEMU 环境中的最后一次采样为
493.5 ns/op；前一次结构相同采样为 642.9 ns/op，说明该微基准受宿主调度影响明显，
后续需要增加多用户并行基准。

### 3. Balance read amplification

清算 consumer 在每个订单状态和成交后查询账户余额。这样不会直接阻塞撮合，
但在高频部分成交下会增加数据库读放大。后续应由 Account service 发布余额变更
事件，而不是由清算侧反复读取。

### 4. JSON is not in the Hub benchmark

Hub benchmark 只测内存投影和入队。真实 WebSocket 还会产生 JSON 编码、系统调用
和 TCP 背压成本；下一步需要独立测试 WebSocket writer 和序列化分配。

## GC And Memory

- 全量 Race Detector 期间 GC 完成多轮回收，日志中未观察到持续堆增长。
- Full race max RSS 为 244160 KiB。
- Private Hub benchmark max RSS 为 36604 KiB。
- Router benchmark max RSS 为 23904 KiB。
- 测试前后可用内存保持 37 GiB，未发生 OOM、崩溃或异常 swap 增长。
- CPU profile 的主要采样集中在 map、对象扫描、内存清零和 Hub 发布路径。
- Heap profile 显示 Hub benchmark 的主要分配来自每次消息 payload 逃逸和预分配
  subscription channel。

## Linear Consistency

- 用户级发布线性化点：持有该用户 `userState.mu` 时分配 `sequence` 并写入队列。
- 单市场订单/成交顺序：Router 和该市场 private-data consumer 均为单消费者。
- 三个下游共享相同 engine event sequence 和同一个 trade ID，但 fan-out 入队
  不是跨队列原子操作。
- 余额事件表示清算后的账户快照，与 private order/trade 不共享同一全局事务边界。
- 当前用户级 `sequence` 不持久化，服务重启后重置；重连客户端应通过 REST 重建快照。

## Logs

- `logs/full-race-tests.log`: 全量 Race Detector 测试输出
- `logs/full-race-resource-gc.log`: CPU、RSS、page fault、GC trace
- `logs/coverage.log`: 目标包覆盖率
- `logs/private-hub-benchmark.log`: Hub 吞吐和分配
- `logs/router-fanout-benchmark.log`: 三下游 fan-out 吞吐和 p50/p99
- `logs/private-hub-cpu-top.txt`: Hub CPU 热点
- `logs/private-hub-heap-top.txt`: Hub heap 分配热点
- `logs/router-fanout-cpu-top.txt`: Router CPU 热点
- `logs/router-fanout-heap-top.txt`: Router heap 分配热点
- `profiles/`: CPU 和 heap pprof 原始文件

## Remaining Risks

- 私有事件没有持久化序号、断线补发或跨节点用户路由。
- WebSocket writer、JSON 序列化和真实网络吞吐尚未做独立压力测试。
- topic 过滤会使用户级 sequence 出现预期间隙。
- 浏览器 query token 仅是 demo；生产应使用短期 WebSocket ticket。
- 前端 UI 尚未消费该通道，当前交付边界是可供浏览器和机器客户端接入的后端 demo。
