# 撮合订单簿第一阶段设计

状态：已实现，并已接入 Gateway、Sequencer、WAL replay 与 snapshot restore
分支：`feat/orderbook-core`
参考：`orderbook_design.md`、`Arena.md`、`docs/architecture/storage/memory/memory-design.md`

## 1. 目标与边界

本阶段只处理单交易对、进程内、单写者模型下的订单簿核心，不把网关、持久化、
结算和网络协议混入撮合数据结构。

本阶段目标：

- 价格优先、时间优先（FIFO）。
- 限价单穿价撮合，剩余数量进入订单簿。
- 市价单按最优价格逐档撮合。
- 撤单、部分成交、完全成交和重复订单校验。
- 订单增删不再依赖排序，价格档位有稳定索引。
- 买卖总量、活动订单索引均为 O(1) 更新。
- 对 `Order` 提供可对照的线程受限预分配池和 `sync.Pool` 实现，并将自定义池
  接入生产订单生命周期。
- 给强制 GC 下的分配率、p99/p999、RSS、缺页和缓存计数器留出可重复测试入口。

本阶段不包含：

- WAL、快照、崩溃恢复。
- 多交易对路由和单写者撮合 sequencer loop。
- 资产冻结、清算、手续费。
- WebSocket/L2 增量快照协议。
- 固定点金额和正式撮合形式化证明。

## 2. 核心模型

一个交易对对应一个 `Orderbook`。最终部署时，每个 `Orderbook` 只能由该交易对的
single-writer goroutine 修改。当前 HTTP demo 仍可能并发调用，因此代码暂时保留
一把 `sync.RWMutex` 作为迁移边界；接入单写者撮合 sequencer loop 后应删除该锁。

```text
incoming order
     |
     v
validate + duplicate check
     |
     v
best opposite price level
     |
     +-- crossing? -- no --> rest on own side
     |
    yes
     |
     v
FIFO head order -> partial/full fill -> remove empty level
     |
     +-------------------------------> repeat
```

关键不变量：

1. `askVolume` 等于所有卖档 `TotalVolume` 之和。
2. `bidVolume` 等于所有买档 `TotalVolume` 之和。
3. 价格档位中订单仅通过双向链表增删，链表顺序严格等于接收顺序。
4. `orders` 只索引仍可撤的剩余订单，完全成交和撤单后立即移除。
5. 一个价格档位变空时，必须同时删除 map 索引和 treap 节点。
6. `Order` 只有在成交回报和事件已完成值快照后才能进入对象池；持久化与下游
   队列不得持有内部 `*Order`。
7. 活动订单 ID 必须由 `OrderIDSequencer` 分配，且在当前订单簿内唯一。
8. 当前浮点价格只适用于教学 demo，不构成金融级金额模型。

## 3. 数据结构

### 3.1 价格档位

每个 `Limit` 表示一个价格档位：

```text
Limit(price)
  head -> orderA <-> orderB <-> orderC <- tail
  TotalVolume = sum(remaining size)
  left/right/priority = treap index links
```

选择 treap 而不是每次 `sort.Sort` 的原因：

- 最优价稳定为 O(log N) 查找。
- 插入和删除期望 O(log N)。
- 档位节点直接复用 `Limit` 本身，不额外分配树节点。
- 优先队列语义明确：卖侧价格升序，买侧价格降序。

确定性 hash 根据价格位模式生成 treap 优先级，避免引入全局随机数竞争。

### 3.2 订单 FIFO 链表

`Order` 内嵌 `prev`/`next`，`Limit` 保存 `head`/`tail`：

- 入队 O(1)。
- 撤单和完全成交移除 O(1)。
- 不需要删除后重新排序。
- 与单独分配 `container/list.Element` 不同，链表节点不产生额外堆对象。

### 3.3 索引

`Orderbook` 维护：

- `priceTree`：`PriceTicks` 到 `Limit` arena index 的有序价格索引。
- `orders map[OrderID]uint32`：活动订单到 order arena slot 的 O(1) 查找。
- `askVolume` / `bidVolume`：聚合量，避免每次撮合前扫描所有档位。

读取 API 返回 `BookLevel`/`OrderSnapshot` 的值快照，不把内部链表头暴露给网关。

### 3.4 订单 ID

订单 ID 由 `OrderIDSequencer` 统一分配，布局为正数 63-bit：

```text
bit 63     sign，始终为 0
bits 22-62 41-bit Unix 毫秒（相对 2024-01-01 UTC）
bits 12-21 10-bit node ID
bits 0-11  12-bit 同毫秒序列
```

容量：

- 单 node 每毫秒 4096 个 ID，即约 409.6 万 ID/s。
- 最多 1024 个 node。
- 41-bit 毫秒范围约 69.7 年。

分配规则：

1. Gateway 必须在接收订单时调用 `OrderIDSequencer.NextOrderID()`。
2. `Orderbook` 只接收 `NewOrderWithID`，不自行生成 ID。
3. 同一毫秒内序列耗尽时，sequencer 等到下一毫秒。
4. 系统时钟回拨时返回明确错误，当前 HTTP 入口返回 503，不生成可能重复的 ID。
5. 每个进程必须配置全局唯一的 `SEQUENCER_NODE_ID`，范围 0 到 1023。
6. WAL 必须记录 sequencer 分配的 ID；重放使用 `NewOrderWithID` 复用原 ID，不重新分配。

64-bit Snowflake 值超过 JavaScript 安全整数范围，因此 HTTP JSON 将 ID 序列化为字符串：

```json
{"OrderID":"8127840915275777"}
```

数据库落盘时应使用 `BIGINT UNSIGNED` 或等价的无符号 64-bit 类型。node ID 重复时
Snowflake 无法保证唯一性；节点重启最严格的同毫秒去重仍应由持久化高水位或 WAL 保证。

## 4. 撮合规则

### 4.1 限价单

买单从卖侧最优价开始，只有 `makerPrice <= limitPrice` 才能成交。
卖单从买侧最优价开始，只有 `makerPrice >= limitPrice` 才能成交。

成交价始终使用 maker 价格：

```text
tradePrice = restingOrder.Limit.Price
tradeSize  = min(incoming.Size, resting.Size)
```

穿价部分成交后，剩余数量进入 incoming 自己的价格档位。这样一笔大额限价单可以
先吃掉对手盘，再成为 maker。

### 4.2 市价单

市价单在撮合前检查对侧总可成交量，数量不足时不修改订单簿。执行时使用无穷边界
持续消费最优档，不进入订单簿。

### 4.3 撤单

撤单先减少档位和全局剩余量，再解除 FIFO 链表节点，最后删除订单索引。档位为空时
同步删除价格 map 和 treap 节点。

## 5. 对象池设计

### 5.1 自定义 `OrderPool`

`OrderPool` 按 shard 预分配连续 `[]Order`：

- 初始化后，热点路径不调用 `new`/`make`。
- 每个 shard 由单一 goroutine 使用，不使用 CAS 或互斥锁。
- `top` 是 shard 本地 LIFO 空闲栈。
- shard 头尾加入 cache-line padding，避免不同 worker 写相邻 `top` 造成 false sharing。
- `Release` 会清理 `Limit` 和链表引用，防止复用对象持有旧订单簿引用。
- shard 耗尽时返回 `nil`，由上层决定拒绝流量或进入受控扩容；不在热点路径偷偷分配。
- 生产环境每个交易对的 `Orderbook` 独占一个 shard，容量由
  `EXCHANGE_ORDER_POOL_CAPACITY` 配置，默认每市场 65,536。
- Gateway、市场 worker 和 WAL replay 通过 `PlaceLimitOrderSpec` /
  `PlaceMarketOrderSpec` 进入撮合；snapshot restore 也在同一池中重建活动订单。
- 只有可能挂单的 GTC incoming limit order 从池获取。市价单和 IOC/FOK 永远不会
  留在订单簿，生产路径直接构造，避免池管理成本高于可栈分配对象成本。
- 所有生产 GTC maker 在进入订单簿时都来自该池，因此成交和撤单后可归还。
- 池耗尽返回 `ErrOrderPoolExhausted`，Gateway 映射为 HTTP 429，不隐式扩容。

该池的无锁性来自“线程受限”，适合 single-writer sequencer 热路径。不能把同一个
shard 直接暴露给多个撮合消费者，也不应为了跨 goroutine 归还而把核心池改成 MPMC。

### 5.2 跨 goroutine 归还：bounded MPSC

未来成交回报、风控、清算或网络层可能由不同 goroutine 完成 `OrderLease`。这些
goroutine 只允许把“可归还对象”发送给 sequencer，不允许直接修改 shard：

```text
completion goroutine A --\
completion goroutine B ----> bounded MPSC return queue ---> sequencer only
completion goroutine C --/                                      |
                                                               v
                                               owner-local LIFO OrderPool
```

队列语义必须是 MPSC（Multi-Producer, Single-Consumer）：

- Producer：任意完成订单生命周期的 goroutine，可以并发提交归还请求。
- Consumer：每个交易对唯一的单写者 sequencer。
- Sequencer 批量 drain 后，将 slot 放回自己的本地 LIFO free-index stack。
- 对象获取和对象复用始终由 sequencer 决定，撮合顺序不会由并发消费者决定。

MPSC ring 的实现约束：

1. 固定容量，禁止热点路径动态扩容。
2. Producer 只竞争 enqueue tail；consumer 独占 dequeue head，不需要 MPMC 的双端 CAS。
3. 每个 slot 保存 `order pointer/index + generation`，防止 ABA 和延迟归还释放新租约。
4. 队列满时必须定义背压或拒绝策略，不能静默覆盖未消费 slot。
5. `Order` 只有在成交事件和下游接收者都完成读取后才能进入归还队列。
6. Sequencer 每个循环按预算批量 drain，避免归还流量挤压撮合主路径。

价格时间优先依赖 sequencer 对所有“新订单、撤单和成交状态变更”的串行处理。
MPMC 池允许任意多个消费者同时取得对象，若把它放在撮合或回收路径中，会引入
非确定性的对象交接顺序和额外 CAS cache-line 竞争，破坏 single-writer 的设计边界。

`github.com/Workiva/go-datastructures/queue.RingBuffer` 是 MPMC 有界队列，因此不采用。
它可用于通用多消费者工作队列，但不适合作为本撮合核心的对象池或 sequencer 回收队列。

### 5.3 `SyncOrderPool`

`SyncOrderPool` 是对标准库 `sync.Pool` 的薄封装，作为基线：

- 通常提供更低的稳态访问成本。
- GC 可以丢弃池中对象，尤其是 victim cache 经过后续 GC 后。
- 高并发未命中时会重新分配对象。
- 对象来自不同 span，地址局部性弱于预分配 shard。

### 5.4 生命周期

事件 DTO 只保存 `OrderSnapshot` 值，不保存内部 `*Order`。因此归还边界如下：

- 完全成交 maker 在从 FIFO 链表、价格档位和活动订单索引移除后归还。
- 完全成交、IOC 过期、FOK 失败、市价单结束或校验失败的 incoming order 在撮合
  调用结束前归还。
- 撤单在状态、成交量和索引全部更新并发布值快照后归还。
- 仍挂在订单簿上的活动限价单继续占用池槽，不提前复用。

归还发生在订单簿写锁内，线性化点仍是订单簿状态变更本身；对象复用不改变命令排序、
匹配结果或可见事件顺序。生产池容量属于撮合配置，重启和 replay 时必须保持一致。

### 5.5 相关库评估

`Order` 是固定大小值类型：字段只有整数、浮点数和指针，没有内嵌 map、slice 或
可变长数组。因此可以用“固定 slot + 空闲索引”池化，不需要按请求长度分桶。

本仓库暂不直接采用以下库：

- `libp2p/go-buffer-pool`：它池化 `[]byte`，按 2 的幂容量分 32 个桶，每个桶内部仍是
  `sync.Pool`。它适合网络帧、WAL 编码缓冲和序列化临时区，不适合直接保存带指针的
  `Order`；如果强制 unsafe 转换，会绕开类型安全和 GC 指针可见性。
- `Workiva/go-datastructures queue.RingBuffer`：它是 MPMC 有界队列，不能直接替代
  single-writer 本地池；未来 MPSC 回收集成应单独实现或选择严格的 SPSC/MPSC 结构。
- `langhuihui/gomem`：它提供 `[]byte` 级的 tree/buddy allocator、可回收内存和
  `mmap + MADV_HUGEPAGE`。当前仓库最低声明为 Go 1.18，本地工具链为 Go 1.26.11，
  版本上已可使用；但它明确要求 Malloc/Free 在同一 goroutine，适合后续作为 WAL/事件
  批量缓冲或大页内存实验，不应先于 sequencer 强耦合到订单类型。

本阶段保留固定 slot + 本地 LIFO free-list：没有变长分桶、没有 unsafe 类型转换，
且 `Order` 的 GC 指针布局保持可见。

## 6. 压测方法

### 6.1 稳态 benchmark

命令：

```sh
GOMAXPROCS=64 go test ./internal/engine \
  -run '^$' \
  -bench 'Benchmark(OrderPool|SyncOrderPool)Parallel' \
  -benchmem \
  -benchtime=2s \
  -count=3 \
  -cpu=8,32,64
```

重点读取：

- `ns/op`
- `B/op`
- `allocs/op`

`go test -benchmem` 用于确认稳态分配，不覆盖 GC 后池清空造成的突发分配。

### 6.2 强制 GC 长尾压测

```sh
GODEBUG=gctrace=1 ./bin/poolbench \
  -mode custom \
  -workers 64 \
  -iterations 1000 \
  -in-flight 1024 \
  -gc-every 20ms \
  -sample-every 64
```

每个 worker 每轮先持有 1024 个订单，再统一归还，避免“一次只借还一个对象”这种
无法暴露 `sync.Pool` GC miss 的过轻负载。两个池使用相同 worker 数、在途对象数、
GC 周期和采样比例。程序输出：

- throughput
- runtime malloc/op 与 `TotalAlloc` rate
- p50/p99/p999/max
- GC 次数、pause 总和、GC CPU fraction
- HeapAlloc/HeapSys/NextGC
- `/proc/self/status` 的 VmRSS/VmHWM
- `getrusage(2)` 的 minor/major page faults、user/sys CPU、MaxRSS

MPSC 归还队列实现后，应增加独立的 producer/consumer benchmark：

- 32、64、128 producers，单 consumer。
- 有界队列满载率、拒绝/背压次数和 drain batch 大小。
- enqueue p99/p999、consumer drain 延迟和 sequencer 主路径延迟影响。
- 同一对象 generation，验证延迟归还不会触发 ABA 或双重租约。

### 6.3 CPU 缓存行为

优先使用 `tezc/goperf` 采集：

```sh
./bin/poolbench -cache-counters \
  -cache-events cache-misses,L1D-read-miss,LL-read-miss
```

同时保留 `perf stat` 的软件事件和硬件缓存事件日志。`perfgo` 当前版本要求 Go 1.24，
与本项目 Go 1.22 不兼容，因此本阶段采用 `goperf`；两者最终都依赖 Linux PMU。

当前 KVM 的虚拟 CPU 没有暴露可用 PMU。硬件缓存事件不可用时会记录原始
`perfEventOpen`/`perf stat` 错误，不能把“无数据”解释为“零 cache miss”。此时使用：

- 连续预分配布局与 cache-line padding。
- 强制 GC 后分配次数。
- RSS、页故障和 p99/p999。

作为可观测的局部性旁证，而不是 PMU 的替代品。

## 7. 测试记录

本轮结果与原始日志位于：

```text
docs/testing/2026-11-30-orderbook-pools/
docs/testing/2026-12-01-orderpool-mpsc-design/
```

日志包括 race test、go vet、benchmem、64-worker 强制 GC 压测、
perf 软件事件、perf 缓存事件尝试和 goperf 尝试。

### 7.1 稳态 allocs/op

`go test -benchmem` 在 64 个并行执行单元下：

| Pool | ns/op 范围（3 次） | B/op | allocs/op |
|---|---:|---:|---:|
| custom `OrderPool` | 13.48 - 13.91 | 0 | 0 |
| `sync.Pool` | 1.78 - 1.88 | 0 | 0 |

稳态且没有 GC 清空池时，标准库 `sync.Pool` 的私有本地快路径更快；自定义池增加了
shard 选择、边界检查、对象指针归属校验和显式 reset，约 6-10 ns/op 的代价换来了
GC 下可预测性。

### 7.2 64 worker + 64K 在途订单 + 强制 GC

参数：`workers=64`、`in-flight=1024`、`waves=1000`、`gc-every=20ms`，
总操作量 65,536,000。

| 指标 | custom `OrderPool` | `sync.Pool` | 结果 |
|---|---:|---:|---|
| Throughput | 37.10M op/s | 18.61M op/s | custom 1.99x |
| runtime mallocs/op | 0.000003 | 0.002460 | sync 约 819x |
| TotalAlloc | 0.168 MiB | 210.739 MiB | sync 约 1254x |
| Allocation rate | 0.095 MB/s | 59.827 MB/s | sync 产生真实额外压力 |
| p50 | 0.136 us | 0.492 us | sync 3.62x |
| p99 | 1.669 us | 7.360 us | sync 4.41x |
| p999 | 4.863 us | 26.241 us | sync 5.40x |
| max | 37.553 ms | 54.017 ms | 两者均受强制 STW 影响 |
| forced GC / pause total | 58 / 52.294 ms | 95 / 178.891 ms | sync 的 GC 工作量更高 |
| VmRSS / VmHWM | 22,272 / 22,272 KiB | 23,824 / 32,348 KiB | sync 峰值更高 |
| minor page faults | 3,832 | 13,352 | sync 约 3.48x |
| heap fragmentation proxy | 5.49% | 34.28% | sync 的 in-use 未解释占比更高 |

原始 `runtime_mallocs_per_op` 不是类型级 `allocs/op`，还包含运行时和采样基础设施的
极少量分配；纯池热点由 `go test -benchmem` 更准确地确认 custom 为 0 allocs/op。

### 7.3 分配率基线

为验证机器能够生成题目要求的堆分配压力，同一程序提供不做复用的 `raw` 模式。
64 worker、1024 在途、20 ms 强制 GC 时：

- Throughput：20.67M op/s。
- Allocation rate：约 1,893 MB/s。
- 约 0.61 秒基准窗口内累计分配 1,200 MiB。
- VmRSS 结束时约 134 MiB，VmHWM 约 166 MiB。

该基线覆盖了 >100 MB/s 到 1 GB/s 的分配率区间；custom 池的接近零 alloc 是复用结果，
不是测试机分配能力不足。

### 7.4 系统调用与缓存事件

- `/usr/bin/time -v` 和 `getrusage(2)` 已记录 CPU、page fault、context switch 和 MaxRSS。
- `strace -f -c` 显示 custom 运行 49 次 `mmap`、2 次 `madvise`；sync 运行 51 次
  `mmap`、110 次 `madvise`。后者来自持续池 miss 后的运行时内存管理。
- `perf stat` 成功记录 task-clock、context-switch、CPU migration 和 page-fault。
- 单写者价格索引从 100 档增至 65,536 档时，撤单并在同价重建的耗时由约
  1.09 us/op 增至 1.84 us/op，呈对数增长而非线性扫描。
- 当前 KVM 返回 `No supported events found`，无法采集 cache-references/cache-misses。
- `goperf` 返回 `perfEventOpen : no such file or directory`。

因此不能给出本机真实 LLC/L1 cache miss rate。二进制没有伪造该指标；局部性结论只基于
固定 slot 连续布局、cache-line padding、GC 分配差异和长尾结果。

### 7.5 MPSC 设计修正后的当前池复测

在 Go 1.26.11 下重新验证当前 LIFO `OrderPool`：

- `go test -v -race ./...`：25 tests pass，无 race，无崩溃。
- 64 路稳态：`10.25 - 11.01 ns/op`，`0 allocs/op`。
- 64K 在途 + 20 ms 强制 GC：46.50M op/s，p99 0.470 us，p999 6.253 us。
- 同一轮 `sync.Pool`：19.94M op/s，p999 16.630 us，总分配 105.277 MiB。
- 当前 LIFO 池堆碎片代理 7.18%，`sync.Pool` 为 35.43%。

本轮没有重新实现 RingBuffer 或 MPSC。RingBuffer 实验未采用，MPSC 归还路径仍为
下一阶段设计项，因此没有宣称 MPSC 性能数据。

## 8. 结果解释

`sync.Pool` 在“固定一个热对象反复借还”的稳态 microbenchmark 中非常强，因此只测
`ns/op` 会得出错误结论。订单簿真实压力中同时存在大量活动订单，GC 会逐步丢弃池对象；
`sync.Pool` 随后重新走分配器，带来额外 malloc、page fault 和延迟长尾。自定义池的
代价是稳态多几纳秒、必须预分配、必须遵守单 shard 所有者和显式归还规则。

跨 goroutine 归还的 MPSC 队列目前是设计项，尚未进入 benchmark。不能用 MPMC
RingBuffer 的吞吐替代这项验证；实现后必须单独测量 producer 数量、队列满载和
sequencer drain 预算。

强制 GC 本身的 STW 仍会给自定义池带来毫秒级 max spike，说明“对象池”不能消除
Go runtime GC；它只能降低池对象造成的分配和扫描压力。生产级低延迟仍需控制活堆、
批量事件、固定容量和后续 runtime/部署调优。

## 9. 已知风险与下一阶段

- 当前 `Orderbook` 仍有过渡性互斥锁，下一步接入 per-symbol sequencer 后移除。
- `Trades` 仍为无界内存切片，生产环境需要环形事件缓冲区或异步 outbox。
- `[]Match` 仍按成交数量分配，后续应使用可复用撮合事件批次。
- 价格、数量和档位总量已切换为 `PriceTicks/QtyLots`；基准或扩展协议也必须使用
  同一套整数刻度，不能再把 `float64` 引入撮合数据面。
- 自定义池要求显式 shard ownership 和显式归还；生产路径已接入，原有直接传入
  `*Order` 的测试/调试接口仍由调用方管理生命周期。
- 跨 goroutine 归还尚未实现；下一阶段使用 bounded MPSC 回收到 sequencer，禁止
  MPMC 多消费者直接复用订单。
- 价格档位使用期望 O(log N) 的 treap，后续应增加随机化顺序、长时间 soak test 和
  Porcupine 历史检查。
- 当前设计是单机步骤，不代表已满足跨节点线性一致性。
