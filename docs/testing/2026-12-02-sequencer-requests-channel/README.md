# Sequencer Requests Channel Load Test - 2026-12-02

## 1. 目标

本次压测针对当前 `sequencer.Sequencer.Submit` 到 `requests` channel、WAL、
market apply 和响应唤醒的完整请求路径，并增加同容量裸 buffered channel 作为
基线。

重点回答：

- 每个请求创建一个 goroutine 时，5 万、10 万、20 万、50 万并发等待者的吞吐量。
- `chan sequenceRequest` 在大量阻塞生产者下的 P50/P99/P99.9/max 尾延迟。
- 请求分配量、GC 次数与停顿、CPU 消耗、RSS、GC 后存活 heap 和碎片代理指标。
- GC 扫描大量 goroutine 栈时对吞吐和尾延迟的影响。

分支：`feat/sequencer-request-loadtest`

基线提交：`2eb1ed586ab1dcfc3f08508086229968a6922d91`

## 2. 测试环境

| Item | Value |
| --- | --- |
| CPU | QEMU Virtual CPU version 2.5+ |
| Logical CPUs | 32 |
| GOMAXPROCS | 32 |
| Memory | 62 GiB |
| Swap | 4 GiB, 测试期间未使用 |
| Go | go1.26.11 linux/amd64 |
| Kernel | Linux 7.0.0-28-generic |
| 系统负载 | 测试开始时 load average 3.70 |

这是 KVM 虚拟环境，且未固定 CPU、未关闭后台负载。绝对数值适合定位扩展
趋势和风险，不应直接作为生产容量上限。

## 3. 方法

压测程序：

`source/backend-final/cmd/sequencerbench`

两种模式：

- `sequencer`：每个请求 goroutine 调用 `Sequencer.Submit`，包含 ingress 校验、
  `requests` channel 排队、WAL 批量 append/fsync、per-market apply 和 response
  channel 唤醒。
- `channel`：相同数量的请求 goroutine 向容量为 `MaxBatch*4` 的裸 buffered
  channel 发送 response channel，由单消费者接收并回复，用于隔离 Go channel
  和 goroutine 调度成本。

统一条件：

- 启动前先创建全部 goroutine，并让它们在同一个 `start` channel 上阻塞。
- 主 goroutine 关闭 `start` 后，所有请求同时进入待发送状态。
- 延迟从统一释放时刻开始，到该请求收到响应结束。因此包含 channel 排队、
  goroutine 调度、WAL 和 market apply，不是空闲队列的单次操作微基准。
- Sequencer 使用 2 个 market、`MaxBatch=128`、`MaxDelay=1ms`。
- 请求为不交叉的限价买单，同一价格档最多 100 档，订单簿执行成本不是主要变量。
- 每个规模运行在独立进程中，避免上一轮堆和 goroutine 状态污染。
- 自然 GC 使用 `GOGC=100`；额外执行 10 ms 强制 GC 对照，用来放大 GC 开销。

说明：这是“一次性突发、每个请求一个 goroutine”的压力模型，不等同于固定
连接池或固定 worker 的稳态吞吐。P99 中很大一部分是大规模 goroutine 唤醒和
排队延迟，而不是单次订单匹配延迟。

## 4. 吞吐与尾延迟

单位：延迟为 ms，吞吐为 requests/s。

| Mode | Goroutines | Throughput | P50 | P99 | P99.9 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| channel | 50,000 | 90,619 | 412.658 | 550.973 | 551.450 | 551.747 |
| channel | 100,000 | 87,879 | 861.855 | 1,134.389 | 1,137.482 | 1,137.919 |
| channel | 200,000 | 87,569 | 1,737.614 | 2,274.680 | 2,283.374 | 2,283.896 |
| channel | 500,000 | 88,424 | 4,310.798 | 5,630.237 | 5,653.899 | 5,654.539 |
| sequencer | 50,000 | 37,116 | 1,003.595 | 1,339.314 | 1,347.101 | 1,347.120 |
| sequencer | 100,000 | 35,517 | 1,860.461 | 2,800.725 | 2,813.121 | 2,815.518 |
| sequencer | 200,000 | 36,797 | 3,751.340 | 5,407.214 | 5,431.291 | 5,435.288 |
| sequencer | 500,000 | 37,213 | 8,721.378 | 13,363.205 | 13,429.483 | 13,436.309 |

观察：

1. 裸 channel 在 5 万到 20 万 goroutine 之间吞吐稳定在约 8.8-9.1 万 req/s，
   没有继续随 GOMAXPROCS 扩展，说明瓶颈已经转为 goroutine 调度和 channel
   唤醒，而不是可用 CPU 核数。
2. Sequencer 稳定在约 3.6-3.7 万 req/s，约为裸 channel 的 40-42%。当前
   `MaxBatch=128` 下，每批请求仍需要一次 WAL 持久化，fsync 形成固定节奏。
3. 吞吐进入平台后，请求数翻倍会近似线性增加排队尾延迟。20 万 goroutine 时，
   Sequencer P99 已达 5.41 s；50 万时达到 13.36 s。
4. P99.9 与 P99 很接近，说明延迟不是少量异常请求偶发超时，而是整个队列的
   完成时间高度集中：最后一排请求必须等待前面的所有请求完成。

原始数据：

- `raw/channel-50k.log`、`raw/channel-100k.log`、`raw/channel-200k.log`、
  `raw/channel-500k.log`
- `raw/sequencer-50k.log`、`raw/sequencer-100k.log`、`raw/sequencer-200k.log`、
  `raw/sequencer-500k.log`
- 对应 `*.time.log` 记录 `/usr/bin/time -v` 的 RSS、上下文切换和页错误。

## 5. GC 与强制 GC 对照

10 万 goroutine、自然 GC 与每 10 ms 强制 GC：

| Mode | GC | Throughput | P99 | GC count | GC pause total | CPU cores |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| channel | natural | 87,879 | 1,134.389 ms | 5 | 2.176 ms | 8.642 |
| channel | forced | 51,028 | 1,922.855 ms | 22 | 28.207 ms | 17.934 |
| sequencer | natural | 35,517 | 2,800.725 ms | 5 | 13.648 ms | 4.374 |
| sequencer | forced | 13,748 | 7,245.238 ms | 66 | 42.883 ms | 22.123 |

10 ms 强制 GC 对照下：

- 裸 channel 吞吐下降 41.9%，P99 增加 69.5%，CPU 从 8.64 核升到 17.93 核。
- Sequencer 吞吐下降 61.3%，P99 增加 158.7%，CPU 从 4.37 核升到 22.12 核。
- `GC pause total` 只记录 STW pause，远小于整体损失。主要成本是并发标记阶段
  扫描大量 goroutine 栈和调度器结构，造成 CPU 抢占、cache 破坏和后续唤醒变慢。

自然 GC 也随规模放大：

| Mode | Goroutines | GC count | GC pause total | Max pause |
| --- | ---: | ---: | ---: | ---: |
| channel | 50,000 | 4 | 1.254 ms | 0.713 ms |
| channel | 100,000 | 5 | 2.176 ms | 1.423 ms |
| channel | 200,000 | 6 | 2.406 ms | 1.366 ms |
| channel | 500,000 | 7 | 4.140 ms | 2.031 ms |
| sequencer | 50,000 | 5 | 10.528 ms | 6.339 ms |
| sequencer | 100,000 | 5 | 13.648 ms | 10.101 ms |
| sequencer | 200,000 | 5 | 22.951 ms | 18.792 ms |
| sequencer | 500,000 | 5 | 48.344 ms | 45.967 ms |

Sequencer 的 GC pause 随 heap 和存活对象增长明显，原因是 WAL payload、
request/response channel、批量切片和订单簿对象共同扩大了 GC 工作集。

`GODEBUG=gctrace=1` 诊断日志进一步显示：

- 裸 channel 的 GC 工作集堆栈部分从 1 MiB 增长到约 35 MiB。
- Sequencer 的 GC 工作集堆栈部分从 4 MiB 增长到约 87 MiB。
- Sequencer 后期一次 GC 的标记阶段约 102-860 ms，对应并发标记/assist 的
  大量 CPU 消耗，而不是 STW pause 本身。

日志：

- `raw/channel-100k-gctrace.log`
- `raw/sequencer-100k-gctrace.log`

## 6. 分配与内存

| Mode | Goroutines | Alloc/request | Malloc/request | Max RSS | Pre-GC HeapAlloc | Post-GC HeapAlloc |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| channel | 50,000 | 952.60 B | 5.943 | 151 MiB | 40.289 MiB | 24.752 MiB |
| channel | 100,000 | 957.15 B | 5.986 | 298 MiB | 80.044 MiB | 48.492 MiB |
| channel | 200,000 | 958.44 B | 6.000 | 593 MiB | 159.667 MiB | 95.948 MiB |
| channel | 500,000 | 957.95 B | 6.000 | 1,447 MiB | 398.041 MiB | 238.243 MiB |
| sequencer | 50,000 | 2,312.25 B | 13.124 | 337 MiB | 71.269 MiB | 24.820 MiB |
| sequencer | 100,000 | 2,304.16 B | 13.082 | 674 MiB | 154.077 MiB | 48.541 MiB |
| sequencer | 200,000 | 2,308.09 B | 13.133 | 1,344 MiB | 317.032 MiB | 95.979 MiB |
| sequencer | 500,000 | 2,335.17 B | 13.138 | 2,539 MiB | 816.020 MiB | 238.229 MiB |

关键结论：

- 每个 goroutine 即使用裸 channel 也产生约 0.95 KiB 累计分配和约 6 次 malloc。
  主要来源是 goroutine 栈、response channel 和调度器元数据。
- Sequencer 每个请求约 2.3 KiB、13.1 次 malloc，比裸 channel 多约 1.35 KiB
  和 7.1 次 malloc。
- 50 万 Sequencer goroutine 的进程最大 RSS 达到约 2.54 GiB。
- GC 后存活 heap 从 50k 的约 24.8 MiB 增长到 200k 的约 96 MiB，主要随订单簿
  中未撤销订单线性增长。
- GC 后 fragmentation proxy `(HeapInuse-HeapAlloc)/HeapInuse` 在 10%-19%；
  本测试没有发现持续失控，但该比例只是短时代理，不等于完整的内存碎片证明。
- heap profile 结束时约 49.7 MiB 存活，其中约 48.5 MiB 累计归因于 goroutine
  栈分配，说明当前最大的内存结构不是 channel 缓冲本身，而是大量并发 goroutine。
- 50 万规模下未发生 OOM、swap 或 major page fault，但进程峰值 RSS 已不适合
  作为单机常驻容量假设。

## 7. Profile

10 万 Sequencer 请求，带 CPU/heap profile 的诊断运行吞吐约 3.68 万 req/s，
与无 profile 结果接近。

CPU top：

| Symbol | Flat | Cumulative | 分析 |
| --- | ---: | ---: | --- |
| `runtime.(*lfstack).pop` | 33.98% | 34.05% | goroutine/stack 相关运行时竞争 |
| `runtime.markroot` | 1.12% | 56.36% | GC 标记根本，扫描大量 goroutine 栈 |
| `runtime.getempty` | 4.83% | 38.88% | 获取 runtime span/结构 |
| `runtime.futex` | 6.54% | 6.54% | 阻塞与调度唤醒 |
| `runtime.selectgo` | 0.89% | 8.40% | channel/select 排队 |

Allocation top：

| Symbol | Alloc space | Share |
| --- | ---: | ---: |
| `runtime.mallocgc` | 59.51 MiB | 24.50% |
| `Sequencer.commit` | 29.41 MiB | 12.10% |
| `Sequencer.Submit` | 29.00 MiB | 11.94% |
| `Sequencer.collect` | 24.24 MiB | 9.98% |
| `Market.begin` | 16.50 MiB | 6.79% |
| `engine.NewOrderWithSpec` | 14.50 MiB | 5.97% |

Profile 产物：

- `profiles/sequencer-cpu.pprof`
- `profiles/sequencer-mem.pprof`
- `profiles/sequencer-cpu-top.txt`
- `profiles/sequencer-mem-alloc-top.txt`
- `profiles/sequencer-mem-inuse-top.txt`

## 8. 风险与优化方向

1. 不要让几十万个请求各自阻塞在一个 goroutine 上等待 response channel。
   应使用有界 worker pool、批提交 API、异步 completion/outbox 或连接级复用。
2. `Submit` 每请求创建两个 channel：`requests` 中的 response 和 market apply
   response。可引入 pooled completion、seq-based waiter registry 或批量回执。
3. `requests` channel 容量较小，饱和时大量 goroutine 直接阻塞。若保留 channel，
   应由 ingress 层做限流和队列水位控制，避免 goroutine 数量成为背压缓冲。
4. WAL fsync 决定批量上限节奏。应把“channel/调度吞吐”和“持久化吞吐”拆开测量，
   评估 group commit、更大批次和异步持久化边界。
5. GC 的主要成本来自扫描大量 goroutine 栈，而不是 STW pause。限制 goroutine
   数量、减少短命 request 对象和 channel 分配，比单纯调大 `GOGC` 更有效。
6. 当前结果没有证明长时间运行下没有内存碎片。下一步需要固定 goroutine 数量的
   长稳压测，并采集 `runtime/metrics` heap class、RSS/live heap 比例和数小时 GC
   趋势。

## 9. 正确性与构建

| 检查 | 结果 | 日志 |
| --- | --- | --- |
| Build | PASS | `build.log` |
| Go Vet | PASS | `go-vet.log` |
| `go test -race ./...` | PASS | `race-tests.log` |
| Harness `go run -race` 小规模 | PASS | `harness-race.log`、`harness-channel-race.log` |
| 50k/100k/200k/500k 压测 | PASS，0 errors | `raw/*.log` |
| 强制 GC 对照 | PASS，0 errors | `raw/*gc10ms.log` |

原始命令和 profile 分析命令见 `commands.log`。

