# 业务代码与架构代码分离设计方案（冷热双轨与确定性状态机架构）

> **状态**：架构设计方案（指导后续重构与分布式演进）
> **适用范围**：`source/backend-final/` 单体全链路与分布式多进程部署形态
> **关联文档**：[后端架构分层与缺口分析](./distributed/backend-architecture-and-gaps.md)、[Hertz 网关设计方案](./distributed/gateway/hertz-gateway-design.md)、[Sequencer v3 设计](./engine/sequencer/sequencer-v3.md)、[不可变撮合事件](./engine/immutable-events.md)、[定点数规范](./engine/fixed-point.md)、[订单生命周期 TLA+ 规约](./engine/order-lifecycle/README.md)

---

## 1. 背景与核心命题

随着项目从教学单体 Demo 向**多品种、高并发、低延迟的分布式撮合系统**演进，代码库需要系统性地推进**业务代码（Business Logic）与架构代码（Architecture / Infrastructure Runtime）的分离**。

然而，高频交易与撮合系统的分离哲学，与传统 Web 后端（如多层洋葱架构、Clean Architecture 逐单接口抽象、重度依赖注入容器）截然不同：

- **传统 Web 分离的目标**是隔离业务规则与数据库/框架，通常代价是细粒度 `interface` 动态派发、每请求上下文穿透、逐对象堆分配以及散落在各层的并发锁。在微秒级核心链路中，这种抽象税会直接破坏编译器内联、污染 CPU 指令/数据缓存（I-Cache / D-Cache），并放大 Go GC 扫描与写屏障（Write Barrier）延迟毛刺。
- **本项目的分离目标**只有三个核心命题：
  1. **隔离不确定性（Isolate Non-Determinism）**：将网络抖动、磁盘 `fdatasync`、系统时钟 `time.Now()`、随机数、ID 发号、并发竞争与控制面租约变更全部拦截在业务内核边界之外。
  2. **保证状态机确定性（Guarantee Deterministic State Machine）**：确保在给定初始状态快照 $S_0$ 与定序指令流 $C_1, C_2, \dots, C_n$ 的前提下，主节点实时执行、备节点日志复制（Replication）、崩溃后 WAL 重放（Replay）、离线行情回放（NASDAQ ITCH Replay）以及 Porcupine 线性一致性检验产出 **100% 一致** 的内存状态与输出事件序列。
  3. **将性能优化收口在架构层统一解决（Centralize Mechanical Sympathy）**：让业务代码专注于纯粹的交易与账本规则（价格-时间优先、GTC/IOC/FOK、保护限价、资金预冻结与成交划转算术），而把无锁环形队列、WAL 组提交（Group Commit）、分片并发调度、Arena 内存池、缓存行对齐（Cache Line Padding）和批量零拷贝编解码全部收口到架构层攻克。

---

## 2. 冷热路径双轨分治总纲

系统严禁“一刀切”地使用同一种分层模式，而是按**冷路径（外围业务域）**与**核心热路径（确定性交易内核）**采取两套截然不同的分离策略。

### 2.1 全景冷热边界拓扑

```mermaid
flowchart TB
    subgraph ColdIngress["冷路径与外围接入层 (常规清晰分层 + 接口解耦)"]
        GW["接入网关 Hertz HTTP / WS (鉴权 / 限流 / 熔断 / 路由)"]
        Peripheral["外围业务模块 (用户开户 / API Key / 充提状态机 / 历史查询)"]
        CP["控制面治理 (etcd 选主 Epoch / K3s 配置监控 / 交易开关)"]
    end

    subgraph Boundary["冷热转换边界 (架构适配壳 Ingress & Egress Codec)"]
        CodecIn["入站归一化 (Symbol->MarketID / 定点数转换 / 发号 / 幂等门控)"]
        CodecOut["出站投影与转换 (RejectCode->错误消息 / 只读快照发布 / 二进制扇出)"]
    end

    subgraph HotShell["热路径架构运行时层 (接管全部并发 / 批次生命周期 / 内存所有权 / I/O)"]
        RingIn["有界无锁入口 MPSC RingBuffer + Admission Control"]
        SeqStage["定序与持久化管线 (单点授时 AcceptedAt + WAL 双水位 Group Commit)"]
        Workspace["预分配批次工作区 BatchWorkspace (CommandBatch / EventBuffer / ResultBuffer)"]
        Scheduler["分片单写者调度器 (Per-Shard / Per-Market Single-Writer Workers)"]
        RingOut["出站无锁 SPSC/MPSC EventRing + Replication / Outbox 批写"]
    end

    subgraph HotCore["热路径纯确定性业务内核 (单线程无锁 / 零 I/O / 批次借用填充)"]
        RiskCore["内存风控与热账本核 (PrepareBatch 预冻结 / FinalizeBatch 结算解冻)"]
        MatchCore["核心撮合状态机 (ApplyBatch 价格-时间优先 / 无指针 Arena & B-Tree)"]
    end

    subgraph ColdAsync["冷路径异步持久化与消费层 (常规分层 + 幂等批处理)"]
        Clearing["异步清结算与落库 (MySQL 账本批写 / Outbox -> Kafka)"]
        Analytics["历史归档与对账 (ClickHouse 成交流 / tradereconcile)"]
        Push["实时推送网关 (MarketData 增量深度合并 / PrivateData 用户回报)"]
    end

    GW --> Peripheral
    CP -. "原子快照只读下发" .-> GW
    CP -. "Epoch Fencing" .-> CodecIn
    GW --> CodecIn
    CodecIn --> RingIn
    RingIn --> SeqStage
    SeqStage --> Workspace
    Workspace --> Scheduler
    Scheduler -- "1. PrepareBatch (借用缓冲区)" --> RiskCore
    Scheduler -- "2. ApplyBatch (指令批进, 事件批填)" --> MatchCore
    Scheduler -- "3. FinalizeBatch (消费批事件)" --> RiskCore
    Scheduler --> RingOut
    RingOut --> CodecOut
    CodecOut --> Push
    RingOut --> Clearing
    Clearing --> Analytics
```

### 2.2 冷路径 vs 核心热路径六维分离策略对照

| 架构维度 | 冷路径 / 外围模块（常规分层） | 核心热路径（确定性内核 + 架构外壳） |
| :--- | :--- | :--- |
| **覆盖模块** | 接入网关 REST/WS、用户与鉴权、账户/订单历史查询、充提托管状态机、运营与控制面配置、异步落库（MySQL/ClickHouse）与对账 | 定序流水线（Sequencer）、内存风控与热态预冻结账本（In-Memory Risk/Account Core）、核心撮合引擎（Matching Engine / Orderbook） |
| **核心设计目标** | 职责清晰、易于扩展业务规则、方便 Mock 单测、可替换外部存储与中间件 | 极致吞吐与确定性低尾延迟（P99/P99.9）、比特级状态可重放、稳态零堆分配（Zero-Alloc）、零锁竞争 |
| **抽象边界粒度** | 请求级 / 实体级 / 用例级（如 `CreateWithdrawal`、`ListOrders`、`VerifyAPIKey`） | **粗粒度批次级 / 流水线阶段级**（`PrepareBatch`、`ApplyBatch`、`FinalizeBatch`，整批指令进、整批事件出） |
| **多态与解耦手段** | 标准 Go `interface` 依赖注入（Service -> Store/Client 接口）、中间件洋葱管线 | **规避热路径动态派发**：内部采用具体类型（Concrete Types）、静态组合与泛型单态化；仅在批次级装配点保留编译期/启动期静态绑定 |
| **数据结构设计** | 常规领域模型与 DTO，允许 `string`、`time.Time`、切片/指针与 JSON/SQL 标签 | **业务结构主动配合架构物理约束**：定点数、字典化整型 ID、扁平值类型、消除内部指针实现 GC `noscan`、64B 缓存行对齐 |
| **并发与生命周期** | 请求绑定 `context.Context` 超时传播；连接池、常规 Mutex/事务隔离与无状态水平扩容 | **架构层 100% 垄断并发、I/O 与生命周期**；业务核心完全单线程无锁（Single-Writer），不感知 goroutine、锁、Channel 与 `context.Context` |

### 2.3 冷路径模块常规分层规范（简述）

外围模块直接沿用成熟的四层单向依赖结构，不做过度性能优化：

1. **传输适配层（Transport / Handler）**：`internal/gateway/{server,middleware,distributed,http,ws}`，负责 HTTP/WebSocket 协议编解码、参数格式校验、鉴权提取、限流熔断与 W3C `traceparent` 注入。
2. **应用与领域服务层（Application & Domain Service）**：`internal/auth`、`internal/user`、`internal/funding`、`internal/clearing`、`internal/tradereconcile`，编排业务状态机（如充提幂等流转）与跨仓储协调。
3. **端口接口层（Repository / Client Interfaces）**：由业务服务包按需定义最小依赖接口（如 `account.Store`、`funding.Store`、`custody.Provider`、`router.MatchingBackend`）。
4. **基础设施实现层（Infrastructure Adapters）**：`internal/storage/{mysql,clickhouse}`、`internal/controlplane/{etcd,k8s}`，封装连接池、游标分页 SQL、事务重试与外部客户端。

---

## 3. 现状代码库的冷热耦合诊断

当前仓库已经在核心性能方向上打下了若干关键基础：

- **已具备的良好资产**：`internal/fixedpoint` 定点数算术、`internal/engine/arena.go` 基于 `uint32` 索引的无指针 `orderArena`/`limitArena`、`internal/engine/event.go` 值语义不可变事件、`internal/ringbuffer/mpsc` 64B 缓存行填充队列，以及 `internal/architecture/layering_test.go` 基于 `go list -deps` 的依赖守卫测试。

但对照“冷热双轨与五大分离原则”，当前热路径仍存在 **6 处典型的业务与架构交织问题**，需要在演进中解耦：

| 编号 | 耦合反模式 | 当前代码位置 | 造成的确定性或性能隐患 |
| :--- | :--- | :--- | :--- |
| **G1** | **架构核心反向耦合网关胶水，热路径混入 JSON** | `internal/gateway/http/unified_transaction.go` 实现 `unifiedAccountApplier` 注入 `sequencer`；`command.Transaction.AccountEffects` 为 JSON 编码的 `[]account.Mutation` | 热路径状态机逻辑散落在 HTTP 网关包内；`encoding/json` 反射编解码在定序应用阶段制造不必要的 CPU 与堆分配开销。 |
| **G2** | **逐单跨越边界 + 撮合最内层 `interface` 动态派发** | `sequencer/market.go:applyCommand` 逐笔调 `Orderbook`；`Orderbook` 持有 `events EventSink` 接口并在每次成交时逐条调 `Publish(Event)` | 一笔吃单扫过 $K$ 个 Maker 档位时，在最紧凑的撮合循环内触发 $2K+2$ 次接口虚表调用与跨队列原子同步，打断循环局部性。 |
| **G3** | **并发锁侵入业务结构体（“半单写者”妥协）** | `engine.Orderbook` 内含 `mu sync.RWMutex`、`epoch atomic.Uint64` 和 `singleWriter` 分支；`sequencer.Market` 外层又持 `gate *sync.Mutex`；`account.MemoryStore` 混杂 4 把锁/条件变量与余额扣减算术 | 业务核心被迫承担线程安全心智负担；外部网关协程仍可直接调 `book.OpenOrder()`（甚至 `market.go:155` 每单撮合后二次查表 `OpenOrder`），造成读写跨核争抢。 |
| **G4** | **内存所有权倒置（业务层分配切片向上返回）** | `PlaceLimitOrderSpec` / `PlaceMarketOrderSpec` 返回 `([]TradeEvent, error)`；`PrepareStages` 分配/扩容错误切片 | 业务核心在热路径上负责结果容器内存分配并向调用方移交所有权，难以统一生命周期与零分配复用。 |
| **G5** | **`string` 污染热路径结构，破坏 GC `noscan`** | `command.Command.Market`、`engine.Event.Market`、`ReservationEffect.Currency/ReservationID`（含 `"order:"+strconv.FormatUint(...)`）均含 `string` | Go 中 `string` 含底层字节指针，导致 RingBuffer 槽位、批次数组与账本索引全部落入 GC 指针扫描区并触发写屏障。 |
| **G6** | **热路径业务拒绝使用 `fmt.Errorf` 动态分配** | `Orderbook` 与 `MarketRules` 校验失败时调用 `fmt.Errorf("price %v is not aligned...", ...)` | 恶意或高频无效订单（如步长错配、FOK 不满足、撤单不存在）会触发大量字符串格式化与堆逃逸，形成拒绝路径性能退化。 |

---

## 4. 核心热路径五大分离原则与落地设计

热路径彻底摒弃传统“Controller -> Service -> Repository”分层，采用 **“高性能架构外壳（Architecture Runtime Shell） + 纯确定性业务内核（Pure Deterministic Core）”** 架构。两者之间严格遵循以下五大原则划定边界。

### 4.1 原则一：以“指令进、事件出”划定确定性边界

> **核心定律**：一切非确定性在进入业务内核前必须被架构层固化为**不可变指令（Command）**；业务内核的一切状态变更与外部副作用必须且只能表达为**不可变值事件（Event）**。

状态机的全部行为满足纯函数转移方程：

$$
(S_{t+1},\; E_{\text{batch}},\; R_{\text{batch}}) = F_{\text{core}}(S_t,\; C_{\text{batch}})
$$

其中 $S_t$ 为内存风控账本与订单簿在序号 $t$ 的状态，$C_{\text{batch}}$ 为已定序的确定性指令批次，$E_{\text{batch}}$ 为产出的领域事件序列，$R_{\text{batch}}$ 为每条指令的执行摘要/拒绝码。

#### 边界职责切分

1. **架构层在边界前必须消化的全部不确定性**：
   - **时间源**：仅由 Sequencer Stage 1 单点分配单调不回退的 `AcceptedAtNs int64`，写入 `Command.Timestamp`；业务内核只读该字段。
   - **全局序号与身份**：`WALIndex uint64`、`OrderID uint64`（由 `OrderIDSequencer` 在定序前补齐）、控制面护栏 `Epoch uint64`。
   - **准入与环境门控**：控制面 `TradingMode`（`NORMAL` / `CANCEL_ONLY` / `HALTED`）、`ClientOrderID` 幂等去重、队列满载背压（`MaxInFlight` / `ErrOverloaded`）。
   - **客户端生命周期解耦**：`context.Context` 的超时与取消检查**终止于入站 RingBuffer 预留之前**。一旦指令进入定序批次并完成 WAL 持久化，无论上游调用方是否断连，状态机都必须确定性地执行完毕（保障 WAL-before-Apply 一致性）。
   - **物理持久化与网络复制**：WAL 编码与 `fdatasync`、主备日志复制（Replication）全部由架构层在调用业务内核前后编排。
2. **业务内核“七不准”硬约束（Hard Redlines）**：
   - 不准接收或传递 `context.Context`；
   - 不准调用 `time.Now()`、`time.Since()` 或任何时钟系统调用；
   - 不准包含 `sync.Mutex`、`sync.RWMutex`、`sync.Pool`、`atomic.*`、`chan` 或启动 `go func()`；
   - 不准执行任何文件、磁盘、Socket、数据库或 RPC 操作；
   - 不准调用 `logrus` / `log` / `fmt.Printf`（慢速 I/O 与格式化严禁入核，观测指标通过批次统计结构体返回给架构层累加）；
   - 不准使用随机数、`map` 无序遍历影响输出顺序（快照导出或批处理若有顺序依赖必须按确定性索引遍历）；
   - 不准将内部 Arena 中的可变结构体指针（如 `*Order`、`*Limit`）暴露到包外。

---

### 4.2 原则二：把抽象边界抬升到“批次（Batch）”而非“单笔订单”

> **核心定律**：架构层与业务层的交互契约永远是**连续内存切片构成的批次**，严禁逐笔跨层调用与逐事件接口回调。

#### 为什么要消灭逐单边界？

当系统吞吐达到 $10^5 \sim 10^6$ ops/s 时，单笔请求留给核心的预算仅有数百纳秒。若架构层以 `for _, cmd := range batch { applier.Prepare(cmd); engine.Apply(cmd); applier.Finalize(...) }` 逐单穿过接口，会导致：
- Go 编译器无法跨 `interface` 内联，每次调用产生虚表跳转与寄存器保存开销；
- 业务内核的指令与热点数据（如 B-Tree 根节点、当前品种 `MarketRules`、用户活跃账户槽位）在多次外部调度之间频繁进出 L1/L2 Cache；
- 每产生一笔 Maker 成交就回调一次 `EventSink.Publish(ev)`，把纯内存算术打碎为高频队列同步。

#### 批次级三阶段流水线契约（静态具体类型组合）

架构层在完成 Stage 1 攒批与 Stage 2 WAL `fdatasync` 后，以**整批事务切片**驱动业务内核的三个紧凑阶段：

```mermaid
sequenceDiagram
    participant WAL as "架构层: Sequencer / WAL Stage"
    participant Coord as "架构层: Shard Coordinator (借用 BatchWorkspace)"
    participant Risk as "业务核: RiskCore (无锁热账本)"
    participant Match as "业务核: MatchingCore (无锁订单簿簇)"
    participant Egress as "架构层: Outbox / MarketStream / Replicator"

    WAL->>Coord: 提交已持久化 CommittedBatch (cmds[0..N), walIndexes[0..N))
    Coord->>Risk: 1. PrepareBatch(cmds, &ws.RejectCodes, &ws.AccountEvents)
    Note over Risk: 紧凑循环完成整批预冻结与前置校验；被拒指令直接标记 RejectCodes[i]
    Coord->>Match: 2. ApplyBatch(cmds, ws.RejectCodes, &ws.MatchEvents, &ws.MatchOutcomes)
    Note over Match: 跳过已拒指令并按品种紧凑撮合；全部事件顺序追加至 ws.MatchEvents
    Coord->>Risk: 3. FinalizeBatch(cmds, ws.MatchEvents, ws.MatchOutcomes, &ws.AccountEvents)
    Note over Risk: 顺序扫描 ws.MatchEvents 批量划转成交资金，并批量解冻终态订单余量
    Coord->>Egress: 4. 一次性批量投递 ws.MatchEvents & ws.AccountEvents，唤醒 BatchCompletion
    Coord->>Coord: 5. ws.Reset() 零分配回收全部底层数组
```

#### 核心批次接口原型（具体类型直接调用，拒绝逐单动态派发）

在生产主路径中，`ShardExecutor` 直接持有具体业务核结构体 `*riskcore.Core` 与 `*matchingcore.ShardBooks`（或在需要替换测试桩时使用 Go 泛型静态单态化 `Executor[R, M]`），完全消除热路径虚表派发：

```go
package matchingcore

import "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/contract"

// ShardBooks 管理同一单写者分片内的多个品种无锁订单簿（数组下标即 MarketID 本地槽位）。
type ShardBooks struct {
	books []*Book // 以紧凑索引寻址，替代热路径 map[string]*Orderbook 哈希查找
}

// ApplyBatch 在单线程紧凑循环内批量执行已通过风控准备的指令。
// - cmds: 架构层传入的只读指令切片（长度 N）
// - preRejects: 阶段 1 风控标记的拒绝码切片（长度 N，非 RejectNone 的位置直接跳过）
// - eventBuf: 架构层借出的预分配事件缓冲区，撮合产生的全部 OrderState/Trade 直接追加至此
// - outcomes: 架构层借出的与 cmds 等长的结果槽位，业务核原地填充状态与成交计数
func (s *ShardBooks) ApplyBatch(
	cmds []contract.Command,
	preRejects []contract.RejectCode,
	eventBuf *contract.EventBuffer,
	outcomes []contract.CommandOutcome,
) {
	for i := range cmds {
		if preRejects[i] != contract.RejectNone {
			outcomes[i] = contract.CommandOutcome{Reject: preRejects[i]}
			continue
		}
		cmd := &cmds[i]
		book := s.books[cmd.MarketSlot]
		if book == nil {
			outcomes[i] = contract.CommandOutcome{Reject: contract.RejectUnknownMarket}
			continue
		}
		outcomes[i] = book.applyOne(cmd, eventBuf)
	}
}
```

> [!TIP]
> 当一个分片承载上百个品种（如 NASDAQ ITCH 多标的回放场景，采用多撮合 Worker 分片并行）时，架构层预先在 `BatchWorkspace` 中按 `WorkerID` 建立紧凑位置索引 `positions []uint32`，每个 `marketApplyWorker` 拿到的依然是一整个 `positions` 批次，在单次任务投递内跑完该分片在本 WAL Commit Batch 中的全部指令。

---

### 4.3 原则三：并发模型与生命周期完全归属架构层

> **核心定律**：业务核心默认且唯一按**单线程无锁（Single-Writer by Construction）**编写；凡是涉及线程、协程、锁、原子唤醒、背压、超时与停机排水的代码，100% 归属架构层。

#### 职责归属严格划分

| 关注点 | 架构运行时层（`sequencer` / `runtime`） | 纯业务内核层（`core/matching` / `core/risk`） |
| :--- | :--- | :--- |
| **并发与互斥** | MPSC/SPSC RingBuffer、Worker 协程绑定、分片路由一致性哈希 | **零锁、零原子操作**（普通内存读写，由架构层的 Single-Writer 调度提供 Happens-Before 保证） |
| **流量治理与背压** | `MaxInFlight` CAS 准入、Ring 满快速返回 `ErrOverloaded`、下游慢消费阻塞策略 | 完全无感知，只处理已获准进入当前批次的切片 |
| **读请求并发隔离** | 消费 `EventBuffer` 异步构建不可变只读投影，通过 `atomic.Pointer` 无锁发布给查询层 | **绝不直接响应跨线程读查询**；移除 `Orderbook.mu sync.RWMutex` |
| **故障分级与熔断** | 捕获非确定性基础设施错误（WAL 写盘失败、状态损坏），触发节点级 `onFatal` 停机切主 | 仅返回确定性值类型 `RejectCode`；严重内部不变量破坏直接 `panic` 交由架构层拦截 |
| **启停生命周期** | 信号监听、停止接收新请求、单向 Drain 各阶段队列、刷盘 Snapshot、优雅关闭连接 | 仅提供纯数据导出/恢复方法 `ExportSnapshot(*SnapshotWriter)` / `RestoreSnapshot(*SnapshotReader)` |

#### 根治“读写争抢订单簿锁”：热路径严格 CQRS

当前单体网关与 `sequencer/market.go:155` 会直接调用 `book.OpenOrder(orderID)` 或 `book.DepthSnapshot()`，迫使 `Orderbook` 保留 `mu sync.RWMutex`。分离方案要求：

1. **撮合结果自包含**：`book.applyOne(cmd, eventBuf)` 返回的 `CommandOutcome` 直接携带 `FinalStatus OrderStatus`、`OrderOpen bool`、`MatchCount uint32`、`EventOffset uint32` 与 `EventCount uint16`。协调器无需再回查 `book.OpenOrder(cmd.OrderID)`。
2. **盘口与订单查询走异步读投影（Read Projection）**：网关查询 `GET /book/:market`、`GET /order/:userID` 一律读取架构层从 `EventBuffer` 派生的只读视图（如 `marketdata.Aggregator` 的 `atomic.Pointer` 惰性快照与网关侧 `OrderIndex` 投影），**任何外部包不得跨协程持有 `*matchingcore.Book` 引用**。
3. **测试兼容包装器外置**：若部分历史并发单测仍需多线程直调单个订单簿，在测试或适配包提供 `SyncedBookWrapper{ mu sync.Mutex; core matchingcore.Book }`，不让锁侵入核心结构体。

---

### 4.4 原则四：内存所有权下沉，业务层只做“借用”与填充

> **核心定律**：谁驱动生命周期，谁拥有内存。架构层分配并管理批次工作区与长期内存池；业务层通过参数“借用（Borrow）”缓冲区并原地填充，绝不在热路径上自发 `make` 切片向外返回。

#### 两类内存的所有权与借用机制

##### 1. 瞬态批次工作区（Transient `BatchWorkspace`）—— 架构层池化，业务层原地填充

架构层为每个定序批次绑定一个预分配的 `BatchWorkspace`（按固定队列深度环形复用，甚至无需经过全局竞争的 `sync.Pool`）：

```go
package contract

// EventBuffer 是架构层拥有所有权、借给业务核填充的连续事件缓冲区。
type EventBuffer struct {
	Items []Event // 启动时按 MaxBatch * AvgEventsPerCmd 预分配高水位容量
}

// Emit 由业务核在撮合/账本循环内调用，原地写入值类型 Event。
// 正常稳态下 len < cap，编译为纯数组下标赋值，零堆分配、零接口派发。
func (b *EventBuffer) Emit(ev Event) {
	b.Items = append(b.Items, ev)
}

func (b *EventBuffer) Reset() {
	// Event 为纯值无指针结构体（noscan），重置长度即完成 O(1) 零成本回收，无需逐元素清零指针。
	b.Items = b.Items[:0]
}
```

**所有权生命周期铁律**：
1. **借用期（Borrow Scope）**：`BatchWorkspace` 中的 `Commands`、`RejectCodes`、`Outcomes`、`MatchEvents` 仅在单次 `PrepareBatch -> ApplyBatch -> FinalizeBatch -> EgressCopy` 流水线周期内有效。
2. **禁止驻留引用**：业务内核严禁将借入的切片保存到自身结构体字段中。
3. **出站拷贝边界**：在 `ws.Reset()` 归还前，架构层已完成同步响应拷贝（写入调用方 `BatchResult`）以及异步事件批量入队（按值拷入 `EventRing` / Outbox 编码缓冲）。若某单超大扫盘批次导致 `cap(b.Items)` 临时翻倍扩容超过封顶阈值（如 `MaxRetainedEvents = 65536`），架构层在 `Reset()` 时自动换回标准容量缓冲，防止瞬时尖峰永久占满内存。

##### 2. 长生命周期状态内存（Long-Lived Arena）—— 预分配无指针连续块

- **撮合状态**：保留并强化现有 `orderArena`、`limitArena`、`priceNodePool`，在启动阶段由架构层根据交易对等级（主力品种 vs 长尾品种）注入预热容量配置（`ArenaConfig`）。IOC / FOK / 市价单继续在栈或结构体内嵌的 `scratchOrder` 上原地撮合，不进出 Arena。
- **风控与热账本状态**：将现有 `map[int64]map[string]Balance` 和 `map[string]reservation` 改造为：
  - 账户余额表：`flatAccountArena []AccountSlot` + 紧凑索引 `map[UserAssetKey]uint32`（其中 `UserAssetKey` 为 `{UserID int64, AssetID uint16}` 的 16 字节无指针键）；
  - 活跃冻结表：`reservationArena []ReservationSlot` + `map[uint64]uint32`（直接以 `OrderID uint64` 为键，彻底消灭 `"order:" + strconv.FormatUint(...)` 字符串分配）。

---

### 4.5 原则五：允许“受控的性能契约”穿透边界

> **核心定律**：拒绝教条式的“领域层物理无关性”。凡是一旦在边界转换就会引发百万次堆分配、指针扫描或精度风险的物理约束，经架构评审后提炼为**受控性能契约包（`internal/contract` & `internal/fixedpoint`）**，合法穿透架构层与业务内核。

本项目明确批准以下 **5 项受控性能契约** 穿透热路径边界：

#### 契约 1：全程定点数契约（`internal/fixedpoint`）
- 价格、数量、成交额统一使用 `PriceTicks (int64)`、`QtyLots (int64)`、`QuoteUnits (int64)`，配合 `MarketRules` 中的 `PriceScale`、`QtyScale`、`QuoteScale`、`ScaleVersion`。
- 十进制字符串解析与格式化仅允许出现在冷路径接入边界（Gateway DTO / ITCH Parser / JSON Wire），热路径内部全为 64 位/128 位定点整数算术。

#### 契约 2：紧凑整型字典契约（Interned IDs，消灭热路径 `string`）
- 定义 `MarketID uint16`（以及分片内连续下标 `MarketSlot uint16`）与 `AssetID uint16`。
- 架构层维护不可变或写时复制（Copy-on-Write）的 `SymbolRegistry`（由启动配置或控制面元数据加载），在冷热边界完成 `"BTC-USDT" <-> MarketID(1)`、`"USDT" <-> AssetID(2)` 的 $O(1)$ 双向映射。
- 核心热路径的 `Command`、`Event`、`AccountMutation`、`ReservationSlot` 内部**一律使用 `MarketID` / `AssetID` / `OrderID(uint64)` / `UserID(int64)`**，不再携带任何 `string`。

#### 契约 3：零指针（GC `noscan`）与缓存行对齐契约
- **零指针结构体约束**：穿透热路径边界的所有高频值类型（`contract.Command`、`contract.Event`、`contract.CommandOutcome`、`matchingcore.Order`、`matchingcore.Limit`、`riskcore.ReservationSlot`）必须保证**递归零指针**（不包含 `*T`、`string`、`[]T`、`map`、`chan`、`func`、`interface`、`error`）。
  - **架构收益**：Go 编译器会将承载这些结构体的切片与 Arena 分配在 `noscan` span 上——无论内存中驻留 500 万笔活跃挂单还是 64K 槽位的 RingBuffer，**GC 标记阶段对其扫描开销恒为 $O(1)$，且结构体赋值不触发混合写屏障（Hybrid Write Barrier）**。
- **缓存行对齐（64 Bytes Cache Line Mechanical Sympathy）**：
  - **架构层跨核游标隔离**：MPSC/SPSC RingBuffer 的 `enqueue`、`dequeue`、`waiting` 游标强制填充 `_ [64 - unsafe.Sizeof(...)]byte`，消除多核生产者与单核消费者之间的伪共享（False Sharing）。
  - **业务核结构体紧凑重排**：`Order` 与 `Limit` 内部按字段对齐从 8 字节（`int64`/`uint64`）-> 4 字节（`uint32`）-> 1 字节（枚举 `uint8`/`bool`）降序紧凑排列，将单个 `Order` 控制在 **64 字节（恰好 1 条 Cache Line）** 以内，单次 L1 Cache Line 加载即可完成价格匹配、剩余量扣减与双向链表解链。

```go
// 示例：严格控制在 64 字节（1 个 Cache Line）内的无指针 Order 内存布局
type Order struct {
	ID              OrderID           // 8B (offset 0)
	UserID          int64             // 8B (offset 8)
	Size            QtyLots           // 8B (offset 16)
	OriginalSize    QtyLots           // 8B (offset 24)
	FilledSize      QtyLots           // 8B (offset 32)
	Timestamp       int64             // 8B (offset 40)
	ProtectionPrice PriceTicks        // 8B (offset 48) -- 若挂单阶段已消费可复用或外置，此处仅占 56B
	limitIdx        uint32            // 4B (offset 56)
	prevIdx         uint32            // 4B (offset 60) -> 前 64B 覆盖撮合吃单热字段！
	nextIdx         uint32            // 4B
	poolSlot        uint32            // 4B
	poolShard       uint16            // 2B
	Status          OrderStatus       // 1B
	Type            OrderType         // 1B
	QuantityUnit    QuantityUnit      // 1B
	TimeInForce     TimeInForce       // 1B
	TermReason      TerminationReason // 1B
	Flags           uint8             // 1B (合并 Bid / Pooled 等布尔位标志)
}
```

#### 契约 4：值类型 `RejectCode` 零分配错误契约
- 热路径业务内核**禁止返回 `error` 接口**（`error` 本质是双字宽 `iface` 含类型指针与数据指针，且 `fmt.Errorf` 必然堆分配）。
- 统一定义紧凑枚举 `type RejectCode uint16`：

```go
type RejectCode uint16

const (
	RejectNone RejectCode = iota
	// 通用与市场规则拒绝 (1~99)
	RejectUnknownMarket
	RejectScaleMismatch
	RejectInvalidOrderID
	RejectDuplicateOrderID
	RejectInvalidTimestamp
	RejectPriceNotPositive
	RejectPriceTickMisaligned
	RejectQtyNotPositive
	RejectQtyLotMisaligned
	RejectQuoteStepMisaligned
	RejectUnsupportedTimeInForce
	RejectUnsupportedQuantityUnit
	RejectOrderNotFound
	// 风控与账本确定性拒绝 (100~199)
	RejectInsufficientBalance
	RejectReservationConflict
	RejectUnknownReservation
	// 内存池确定性容量保护 (200~299)
	RejectOrderArenaExhausted
)
```

- 架构层在冷热出站边界通过静态只读表 `RejectCode.Message()` / `RejectCode.HTTPStatus()` 映射为客户端响应，实现**异常/拒绝路径同样 0 allocs/op**，彻底免疫无效订单洪泛攻击导致的 GC 雪崩。

#### 契约 5：扁平二进制持久化载荷契约
- 废除 `command.Transaction.AccountEffects` 中的 JSON 字节流，统一将热账本变更（充值入账、预冻结、撤单解冻）编码为定长二进制记录追加到 `encodeBuf`，消除 WAL 回放与批处理中的 JSON 反序列化。

---

## 5. 目标代码包结构与单向依赖边界

为保证重构平滑渐进，不破坏现有对外二进制入口（`cmd/exchange`、`cmd/gateway`、`cmd/matching-core` 等），在 `source/backend-final/internal/` 下确立以下四层包拓扑：

```text
source/backend-final/internal/
├── fixedpoint/                 # [契约层] 定点数算术与精度换算（零内部依赖）
├── contract/                   # [契约层] 受控性能契约：MarketID/AssetID、零指针 Command/Event/Outcome、
│                               #          RejectCode、EventBuffer/BatchWorkspace、SymbolRegistry
│
├── core/                       # [热路径·纯业务内核层] 100% 确定性、单线程无锁、零 I/O、零 context
│   ├── matching/               #   <- 演进自 internal/engine 核心算法：Book、ShardBooks.ApplyBatch、
│   │                           #      无指针 Order/Limit Arena、固定扇出 B-Tree（无 sync.RWMutex / EventSink）
│   └── risk/                   #   <- 演进自 internal/risk + internal/account 热账本算术：
│                               #      Partition.PrepareBatch / FinalizeBatch、无指针余额与冻结槽 Arena
│
├── runtime/ (及现有架构底座包)  # [热路径·架构运行时层] 垄断全部并发、队列、WAL I/O、内存生命周期与复制
│   ├── ringbuffer/{mpsc,spsc}  #   64B 对齐无锁队列
│   ├── persistence/{wal,command,outbox} # 二进制编解码缓冲池、双水位 fdatasync Group Commit
│   ├── sequencer/              #   定序授时、Admission Control、BatchWorkspace 池、分片 Worker 调度、
│   │                           #   驱动 core/risk 与 core/matching（移除对 gateway/http 的任何依赖）
│   ├── replication/            #   主备 WAL 帧流式复制与快照截断
│   └── matchingrpc/            #   网关 <-> 撮合分片二进制多路复用 RPC
│
└── [冷路径·边界投影与外围业务层] # 常规分层、接口解耦、面向可维护性与协议兼容
    ├── marketdata/             #   消费 Event 流 -> 增量盘口合并、atomic.Pointer 快照、WS 单次序列化扇出
    ├── privatedata/            #   消费 Event 流 -> 用户级单调序号回报推送
    ├── gateway/                #   Hertz HTTP/WS 接入、鉴权/限流/熔断中间件、ShardRouter、DTO <-> contract 转换
    ├── controlplane/{etcd,k8s} #   分片选主 Epoch、路由发现、配置热加载
    ├── auth/ user/ funding/ custody/ # 用户、认证、充提资金状态机业务服务
    ├── clearing/               #   异步消费 Outbox/Kafka 事件批写持久层
    └── storage/{mysql,clickhouse}    # 关系型账本落盘、列式历史归档与对账 DAO
```

### 5.1 包依赖单向铁律与自动化架构门禁（`internal/architecture`）

架构约束不能仅靠文档自觉，必须升级现有的 [`internal/architecture/layering_test.go`](../../source/backend-final/internal/architecture/layering_test.go)，在每次 `go test ./...` 时通过编译期依赖图、AST 扫描与反射断言强制守护：

1. **`core/*` 与 `contract` 纯净度门禁（`TestDeterministicCorePurity`）**：
   - `go list -deps ./internal/core/... ./internal/contract/...` **严禁出现**：
     - 并发与阻塞包：`sync`、`sync/atomic`（`contract` 中纯只读字典表快照除外，`core/*` 完全禁止）、`net`、`net/http`、`os`、`syscall`、`context`；
     - 非确定性与重反射包：`time`、`math/rand`、`math/rand/v2`、`crypto/rand`、`encoding/json`、`database/sql`、`github.com/sirupsen/logrus`；
     - 任何外层包：`internal/gateway/...`、`internal/sequencer/...`、`internal/persistence/...`、`internal/storage/...`、`internal/controlplane/...`。
   - AST 静态检查：`internal/core/...` 下禁止出现 `go ` 语句（启动协程）与 `chan ` 类型声明。
2. **热路径结构体零指针门禁（`TestHotPathTypesArePointerFree`）**：
   - 使用 `reflect.Type` 递归扫描 `contract.Command`、`contract.Event`、`contract.CommandOutcome`、`matching.Order`、`matching.Limit`、`risk.ReservationSlot` 等核心类型，断言**不存在任何 `Ptr`、`String`、`Slice`、`Map`、`Chan`、`Func`、`Interface` 字段**，确保 100% 落入 Go GC `noscan` 内存区。
3. **结构体尺寸与缓存行门禁（`TestHotPathMemoryLayout`）**：
   - 使用 `unsafe.Sizeof` 与 `unsafe.Offsetof` 断言：`matching.Order` 热字段不跨过预期 Cache Line 边界（例如 `<= 80` 或 `<= 64` 字节），`ringbuffer` 的生产/消费游标偏移差 `>= 64` 字节。
4. **稳态零分配门禁（`TestHotPathZeroAllocations`）**：
   - 在预热后的 `BatchWorkspace` 与 Arena 上运行 `testing.AllocsPerRun(1000, ...)`，断言限价挂单、吃单撮合、IOC/FOK、撤单、改单及各种 `RejectCode` 拒绝路径均为 **`0 allocs/op`**。

---

## 6. 渐进式落地路线图与验证规范

为严格契合项目 **Trunk-Based Development + 独立工作树（`~/projects/crypto-exchange-worktrees`）+ `staging` 压测验证** 的开发规范，分离工作按 **5 个独立可合入、随时可回滚的阶段** 推进，杜绝大爆炸式重写：

| 阶段 | 分支建议 | 核心改造内容 | 验收与不变量门禁 |
| :--- | :--- | :--- | :--- |
| **Phase 1**<br/>受控契约与架构门禁先行 | `feat/hotpath-contracts` | 1. 建立 `internal/contract`：落地 `MarketID`/`AssetID`、`SymbolRegistry`、`RejectCode`、`EventBuffer`、`BatchWorkspace`。<br/>2. 升级 `internal/architecture/layering_test.go`（加入 `noscan` 零指针与包依赖守护）。<br/>3. 将 `Transaction.AccountEffects` 从 JSON 迁移为紧凑二进制编码。 | `go test -race ./...` 全绿；`contract` 核心类型通过 `noscan` 反射校验；WAL 新旧版本解码兼容单测通过。 |
| **Phase 2**<br/>撮合内核去锁、批处理与事件借用 | `feat/matching-pure-core` | 1. 抽离无锁 `internal/core/matching`：移除 `Orderbook` 内部 `sync.RWMutex`、`EventSink` 接口回调、`[]TradeEvent` 返回切片分配与 `fmt.Errorf`。<br/>2. 实现 `ApplyBatch(cmds, preRejects, *EventBuffer, outcomes)`。<br/>3. 移除 `sequencer/market.go` 撮合后的二次 `book.OpenOrder` 查表；外部只读查询统一走快照/事件投影。 | `AllocsPerRun == 0`（含正常撮合与拒绝路径）；TLA+ 对应状态转移单测与 `internal/engine/linearizability_*_test.go`（Porcupine）100% 通过。 |
| **Phase 3**<br/>热账本/风控核下沉与依赖反转 | `feat/risk-pure-core` | 1. 将 `gateway/http/unified_transaction.go` 中的账本准备/结算逻辑提纯下沉至 `internal/core/risk`，彻底切断 `sequencer -> gateway` 的隐式反向耦合。<br/>2. 落地 `PrepareBatch` / `FinalizeBatch` 与基于 `OrderID (uint64)` 的无指针冻结槽 Arena，消除 `"order:"+strconv.FormatUint` 字符串拼接。 | `sequencer` 与 `core/*` 完全脱离 `gateway`；`account` 批处理基准测试 `allocs/op` 显著下降且账本资金守恒单测全绿。 |
| **Phase 4**<br/>分布式 `matching-core` 架构壳收口 | `feat/matching-shell-batch` | 1. 重构 `cmd/matching-core`：将控制面 `TradingMode`、`Epoch` 护栏、幂等缓存、`OrderID` 发号、`SymbolRegistry` 字典转换统一收口至 Ingress 架构适配壳。<br/>2. 支持 RPC 批次提交与内部微批聚合，复用 `BatchWorkspace` 直通 `sequencer` -> `core/matching` -> `replication` & `marketStream`。 | `internal/distributed/linearizability_test.go` 切主与并发注入测试全绿；`cmd/matching-core` 热路径零 JSON、零 `string` 品种查找。 |
| **Phase 5**<br/>`staging` 全链路压测与画像对账 | 合并入 `staging` 验证后合入主干 | 1. 执行单轮完整文件 NASDAQ ITCH 回放测试（从起点读至 `EOF` 后清理退出，不循环）及分布式 `distload` / `k6` 压测。<br/>2. 对比重构前后 CPU 火焰图（确认虚函数派发、锁开销与 `mallocgc`/`gcBgMarkWorker` 占比下降）。 | 按测试规范归档日志至 `docs/testing/YYYY-MM-DD-*`：完整记录吞吐、P50/P99/P99.9、GC 暂停稳定性、Heap InUse/Allocs、RSS 内存碎片、CPU 消耗与索引负担；若任何指标退化必须附根因分析。 |

---

## 7. 开发者速查清单（Code Review Checklist）

在日常提交代码（PR / Worktree Merge）时，用以下 **5 个问题** 快速判定一段代码应归属哪一层、采用何种写法：

1. **这段代码在冷路径还是核心热路径？**
   - 若在网关 HTTP/WS、充提、用户、历史查询、异步落库对账 -> 走**常规分层**，优先写清晰的 `interface`、`context.Context` 和可维护的业务服务。
   - 若在定序后、撮合与热态预冻结账本中 -> 必须进入 **`core/*` + 架构外壳** 规范，适用下方第 2~5 条严苛检查。
2. **是否把非确定性带进了业务核？**
   - 检查 `core/*` 是否出现了 `time.Now`、`ctx`、锁、Channel、日志、I/O 或随机数。若有，一律上移到架构层转换为 `Command` 字段传入。
3. **跨边界调用是“按批”还是“按单”？**
   - 检查是否在循环外层逐笔调用核心接口、或逐笔回调 `Publish(event)`。若是，改为传递切片批次与 `*contract.EventBuffer`。
4. **谁分配了这块内存，里面有没有指针？**
   - 检查业务核是否 `make([]T, ...)` 返回给上层、是否使用了 `fmt.Errorf`、结构体里是否混入了 `string` 或指针。若是，改为借用 `BatchWorkspace`、返回 `RejectCode`、使用字典化 `MarketID`/`AssetID`。
5. **读请求有没有去抢写核心的锁？**
   - 检查查询接口是否直接引用了业务内核实例。若是，改为消费出站不可变 `EventBuffer` 构建无锁读投影。
