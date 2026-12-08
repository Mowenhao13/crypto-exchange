# 限价单与市价单撮合设计

状态：Phase 1-4 已实现，进入后续生产化优化
分支：`feat/limit-market-order-design`
适用范围：单市场内存撮合核心、Gateway 下单语义、WAL 重放和资金预留边界

本轮已落地：

- 订单类型、数量单位、有效期、原始量、成交量和剩余量。
- 市价单深度不足时部分成交并进入 `EXPIRED`，不再整单拒绝。
- 限价 `IOC` 和市价单保护价格。
- quote quantity 市价买单，成交额不超过 quote 预算。
- 限价 `FOK` 全量预检查，无法全成时零成交、零订单簿副作用。
- 每市场 `PriceScale/QtyScale/QuoteScale`、`PriceTick/BaseLotSize/QuoteStep`
  和 `ScaleVersion` 校验。
- Gateway 默认 500 bps 市价保护，也允许显式传入 `ProtectionPrice`。
- 订单终态事件驱动 reservation 释放。
- 权威订单时间和成交事件时间改由 sequencer 在 WAL append 前统一分配。
- command V3、outbox V4 和 snapshot V4 使用整数刻度与显式 scale 元数据，
  旧 WAL/outbox 格式仅在持久化边界解码。
- 完整生命周期 WAL 重放一致性测试。
- Porcupine 并发 place/cancel 线性一致性检查。
- TLA+ 订单生命周期模型和 TLC 有界模型检查。

仍未覆盖的生产化边界：

- TLC 是有界模型检查，不等同于无界形式化证明。
- 账户 reservation 与撮合只通过幂等事件最终一致，尚未成为单一日志事务。

参考实现：

- `external/exchange/apps/backend/src/engine/matcher.rs`
- `external/exchange/apps/backend/src/engine/orderbook.rs`
- `external/High-Frequency-Trading-Matching-Engine/engine/orderbook.go`
- `external/order-matching-engine/src/matching-engine.ts`
- `external/order-matching-engine/src/order-book.ts`

## 1. 结论

限价单和市价单不能只靠两个不同的入口函数区分。撮合核心必须显式保存订单类型、
数量单位、有效期、保护价格、原始数量、已成交数量和剩余数量，否则无法正确表达
部分成交、IOC 过期、盘口深度不足和资金释放。

本设计采用以下默认业务语义：

1. 限价单默认 `GTC`，穿价成交后的剩余数量进入订单簿。
2. 市价单永远是即时执行，不允许进入订单簿。
3. 市价单遇到盘口深度不足时，先成交当前可用数量，再将剩余数量终止。
4. 市价单支持 `BASE` 和 `QUOTE` 两种数量单位。第一阶段只允许买单使用
   `QUOTE`，卖单必须使用 `BASE`。
5. 市价单默认带保护价格。保护价格越界时停止继续穿档，剩余数量终止。
6. 所有撮合结果在单市场 sequencer 内按 WAL 命令顺序产生，事件序号与订单簿状态
   变更共用同一个线性化点。
7. 撮合核心只消费命令中的确定值，不读取实时盘口、系统时钟或外部服务来决定成交。

## 2. 参考实现取舍

### 2.1 `trevortrinh/exchange`

可借鉴的部分：

- 使用 `BTreeMap<price, VecDeque<Order>>` 表达价格优先和时间优先。
- 成交价始终使用 maker 价格。
- 市价单只作为 taker 扫描对手盘，不进入订单簿。
- 市价单未完全成交时，未成交部分不挂单。

不能直接复制的部分：

- 它把有过成交但未完全成交的市价单直接标成 `Filled`，会丢失“计划数量”和
  “实际成交量”的区别。
- 它主要依赖成交结果更新订单簿，核心状态机与数据库、账户操作耦合较深。
- 使用数据库和异步 WebSocket 事件时，需要额外定义幂等和恢复边界。

### 2.2 `High-Frequency-Trading-Matching-Engine`

可借鉴的部分：

- 买盘最大堆和卖盘最小堆分别维护最优价格。
- 同价订单按时间戳保持 FIFO。
- 市价单持续消费最优档，不要求整单深度充足。

不能直接复制的部分：

- 同价时间优先级依赖时间戳，真正的确定性应优先使用 sequencer 接收顺序。
- 该实现的撤单通过重建队列完成，不适合本项目的 O(1) 订单索引和 O(1) 链表摘除。
- 部分成交、IOC 过期、保护价格和资金释放语义不完整。

### 2.3 `order-matching-engine`

可借鉴的部分：

- 明确返回 `remainingQuantity`，市价单不会因为深度不足而错误挂单。
- 明确区分 incoming 和 resting order 的部分成交。
- 测试覆盖了空盘口、多档穿透、同价 FIFO 和撤单。

不能直接复制的部分：

- 价格档位使用线性数组查找，不适合大档位数量。
- 没有自成交保护、持久化、资金冻结、IOC/FOK 和保护价格。
- 市价单部分成交后只返回剩余量，没有定义正式订单终态和终止原因。

## 3. 初始实现差距与本轮状态

| 主题 | 初始问题 | 本轮状态 |
| --- | --- | --- |
| 市价单深度不足 | 撮合前检查总深度，不足则整单拒绝 | 已改为部分成交后 `EXPIRED` |
| 订单数量 | `Size` 在撮合中直接递减 | 已拆分原始量、成交量、剩余量 |
| 数量单位 | 只有 base quantity | 已支持 quote market buy |
| 有效期 | 限价单只有 GTC，市价单隐含 IOC | 已支持 GTC/IOC/FOK 规则 |
| 滑点保护 | 无 | 已加入绝对保护价格 |
| 市价买资金预留 | 按下单瞬间逐档计算精确 quote | 已改为保护价或 quote 预算预留 |
| 重放确定性 | 核心曾可能读取实时时钟 | sequencer 分配唯一命令时间，核心和重放只消费该值 |
| 金额模型 | `float64` 价格和数量 | 已迁移为 `PriceTicks/QtyLots` + scale 元数据 |
| 成交均价日志 | 对成交价求算术平均 | 已改为 VWAP |

## 4. 领域模型

### 4.1 订单类型与数量单位

```go
type OrderType uint8

const (
    OrderTypeLimit OrderType = iota + 1
    OrderTypeMarket
)

type QuantityUnit uint8

const (
    QuantityUnitBase QuantityUnit = iota + 1
    QuantityUnitQuote
)
```

`BASE` 表示数量是基础币数量，例如买入 5 BTC。

`QUOTE` 表示数量是计价币预算，例如花费 10,000 USDT 买入尽可能多的 BTC。
第一阶段只允许市价买单使用 `QUOTE`。市价卖单使用 `QUOTE` 需要额外定义“按
目标收款额卖出多少 base”的舍入和余量规则，暂不纳入第一批实现。

### 4.2 有效期

```go
type TimeInForce uint8

const (
    TimeInForceGTC TimeInForce = iota + 1
    TimeInForceIOC
    TimeInForceFOK
)
```

- `GTC`：成交剩余部分进入订单簿，仅允许限价单使用。
- `IOC`：立即成交可成交部分，剩余部分立即终止。
- `FOK`：提交时预检查能否全部成交；不能全部成交则产生零笔成交并终止。

市价单默认并强制使用 `IOC`。如果请求显式携带其他有效期，网关直接拒绝。

### 4.3 运行态订单

建议将当前含义模糊的 `Size` 改为明确的运行态字段：

```go
type Order struct {
    ID            OrderID
    UserID        int64
    Type          OrderType
    QuantityUnit  QuantityUnit
    TimeInForce   TimeInForce
    OriginalQty   Quantity
    FilledQty     Quantity
    RemainingQty  Quantity
    Bid           bool
    LimitPrice    Price
    ProtectionPx  Price
    Timestamp     int64
    Status        OrderStatus
    TerminatedBy  TerminationReason
}
```

`ProtectionPx` 只对市价单生效：

- 市价买：任何 maker ask 必须满足 `makerPrice <= ProtectionPx`。
- 市价卖：任何 maker bid 必须满足 `makerPrice >= ProtectionPx`。

保护价格必须作为命令字段写入 WAL，不能在撮合时从外部服务重新获取。原因是重放
同一个 WAL 时必须得到完全相同的成交集合。

### 4.4 订单状态

```go
const (
    OrderStatusAccepted OrderStatus = iota + 1
    OrderStatusOpen
    OrderStatusPartiallyFilled
    OrderStatusFilled
    OrderStatusCanceled
    OrderStatusExpired
    OrderStatusRejected
)
```

状态只表示生命周期，成交量由 `FilledQty` 表示。不能使用 `Filled` 状态掩盖
“成交了一部分后被 IOC 终止”的事实。

推荐终态矩阵：

| 场景 | 结果状态 | 剩余数量 | 终止原因 |
| --- | --- | --- | --- |
| 限价 GTC 未穿价 | `OPEN` | 等于原始量 | 无 |
| 限价 GTC 穿价后有余量 | `PARTIALLY_FILLED` | 大于 0，留在订单簿 | 无 |
| 任意订单完全成交 | `FILLED` | 0 | 无 |
| 限价 IOC 有余量 | `CANCELED` | 大于 0，不入簿 | `IOC_EXPIRED` |
| 限价 FOK 无法全成 | `EXPIRED` | 等于原始量 | `FOK_UNFILLABLE` |
| 市价单盘口耗尽后有余量 | `EXPIRED` | 大于 0，不入簿 | `DEPTH_EXHAUSTED` |
| 市价单触发保护价格后有余量 | `EXPIRED` | 大于 0，不入簿 | `PROTECTION_TRIGGERED` |
| 用户主动撤单 | `CANCELED` | 大于 0 | `USER_CANCELED` |
| 请求参数或资金校验失败 | `REJECTED` | 等于原始量 | 具体校验原因 |

`EXPIRED` 和 `CANCELED` 都是终态，但语义不同。交易所客户端、清算和审计应能区分
“用户撤单”和“系统在订单有效期或保护边界到期后终止”。

## 5. 核心不变量

每个活动订单必须满足：

```text
OriginalQty = FilledQty + RemainingQty
0 <= FilledQty <= OriginalQty
0 <= RemainingQty <= OriginalQty
```

其他不变量：

1. `FilledQty` 只能单调增加。
2. `FILLED` 状态的 `RemainingQty` 必须为 0。
3. `CANCELED`、`EXPIRED`、`REJECTED` 不允许保留在订单簿索引中。
4. 市价单和 IOC 订单不得出现在价格档位 FIFO 链表中。
5. 每个价格档位的 `TotalVolume` 等于链表内所有订单 `RemainingQty` 之和。
6. `orders` 索引只包含仍可撤的活动限价单。
7. 每笔 trade 的 `size` 同时增加双方 `FilledQty`，并减少双方 `RemainingQty`。
8. 成交价必须来自 maker 订单，而不是 taker 的限价或保护价格。
9. 同一市场的所有状态变更由 WAL index 和事件 sequence 唯一排序。
10. 重放相同快照和 WAL 命令后，订单簿快照、成交集合、事件 sequence 和订单状态
    必须完全一致。

## 6. 数量、价格与舍入

### 6.1 第一阶段边界

当前实现进入撮合核心前将十进制字符串精确转换为整数最小单位：

- 价格使用 `PriceTicks`，由 `price_scale` 解释。
- base 数量使用 `QtyLots`，由 `qty_scale` 和 `BaseLotSize` 解释。
- quote 金额使用 `QuoteUnits`，由 `quote_scale` 解释。

撮合中的相等比较、加减和乘除都在整数域完成。网关负责拒绝非 tick 对齐或非 lot
对齐的请求。`price_ticks * qty_lots` 使用 128 位快路径或 `big.Int`，不存在
`1e-9` 固定阈值。

### 6.2 Base Quantity

```text
tradeBase = min(taker.RemainingBase, maker.RemainingBase)
```

买入时消耗：

```text
tradeQuote = tradeBase * makerPrice
```

卖出时获得相同 quote 数量。

### 6.3 Quote Quantity

quote quantity 市价买单持有 quote 预算：

```text
maxBaseByBudget = remainingQuote / makerPrice
tradeBase = floor(min(maker.RemainingBase, maxBaseByBudget) / lotSize) * lotSize
tradeQuote = tradeBase * makerPrice
remainingQuote -= tradeQuote
```

约束：

1. 成交 quote 金额永不超过剩余 quote 预算。
2. 因 lot size 向下取整产生的 dust 不继续向更差档位强行消耗。
3. 如果下一档按 lot size 能成交的 base 为 0，则按深度不足终止。
4. `FilledQty` 对 quote quantity 订单表示累计已花费 quote，成交回报同时携带 base size。

## 7. 撮合算法

### 7.1 通用流程

```text
validate command
  -> check duplicate order ID
  -> emit ACCEPTED
  -> FOK precheck, only for FOK
  -> walk opposite book best price
  -> while taker remains and maker crosses boundary:
       tradeQty = f(taker, maker)
       mutate maker and taker
       emit TRADE
       emit maker state
       remove empty level
  -> emit taker final state
```

价格边界：

```text
buy:  makerAsk <= effectiveMaxPrice
sell: makerBid >= effectiveMinPrice
```

限价单：

```text
effectiveMaxPrice = LimitPrice   // buy
effectiveMinPrice = LimitPrice   // sell
```

市价单：

```text
effectiveMaxPrice = ProtectionPx // buy
effectiveMinPrice = ProtectionPx // sell
```

### 7.2 限价单

限价 GTC：

1. 从对手盘最优价开始撮合。
2. 每笔成交使用 maker 价格。
3. 完全成交时进入 `FILLED`。
4. 部分成交后剩余数量进入本方价格档位，状态为 `PARTIALLY_FILLED`。
5. 未发生成交时进入本方价格档位，状态为 `OPEN`。

限价 IOC：

1. 与 GTC 使用相同的价格穿越规则。
2. 剩余数量不进入订单簿。
3. 无成交时状态为 `EXPIRED`，终止原因 `IOC_EXPIRED`。
4. 有部分成交且仍有剩余时状态也为 `EXPIRED`，但 `FilledQty > 0`。

限价 FOK：

1. 在产生任何成交和状态变更前，按当前订单簿预检查是否存在满足价格边界的全量成交。
2. 能全量成交时一次性执行穿档撮合。
3. 不能全量成交时产生零笔 trade，直接 `EXPIRED/FOK_UNFILLABLE`。
4. FOK 预检查只读取当前单写者状态，不产生事件，不产生资金结算。

### 7.3 市价单

市价单不检查“总深度是否足够”，而是执行多档穿透：

1. 从对手盘最优价开始。
2. 价格仍在保护边界内时，逐笔 FIFO 消耗 maker。
3. maker 完全成交后删除空档位。
4. taker 完全成交时状态为 `FILLED`。
5. 盘口耗尽时，如果 `FilledQty == 0`，状态为 `EXPIRED/DEPTH_EXHAUSTED`。
6. 盘口耗尽时，如果 `FilledQty > 0`，状态为 `EXPIRED/DEPTH_EXHAUSTED`，保留实际成交量。
7. 下一档超过保护价格时立即停止，状态为 `EXPIRED/PROTECTION_TRIGGERED`。
8. 市价单无论何种情况都不能进入本方订单簿。

市价单的“部分成交后终止”不是撤单，也不应伪装成完全成交。客户端根据
`status + filledQty + remainingQty + terminatedBy` 重建真实结果。

### 7.4 复杂度

- 最优价查找：当前 treap 为 O(log L)，可后续缓存 best pointer 降为 O(1)。
- 单笔 maker 撮合：O(1)。
- 删除空价格档位：O(log L)。
- 一次订单穿透 k 个档位：O(k log L + f)，其中 f 为成交笔数。
- 活动订单索引、撤单定位和 FIFO 链表摘除：O(1)。

## 8. 滑点保护

保护价格不能只保存在网关配置中，必须成为订单命令的一部分：

```text
market buy:
  maxSpendPrice = request.protectionPrice
  reserveQuote = originalBaseQty * maxSpendPrice

market sell:
  minReceivePrice = request.protectionPrice
  reserveBase = originalBaseQty
```

如果网关提供的是 `maxSlippageBps`，网关在接收请求时基于一个明确报价计算绝对
保护价，然后把绝对值写入命令和 WAL。撮合重放不能再次查询外部盘口。

建议默认限制：

- 市价买单必须提供 `protectionPrice` 或 `quoteQty`。
- 如果客户端只提供 `maxSlippageBps`，上限由市场配置限制。
- 没有可用 BBO 时不能创建相对滑点保护价，应拒绝市价单。
- 保护价格按价格 tick 向上或向下取整，始终偏向保护用户。

## 9. 资金预留与清算

### 9.1 下单前预留

| 订单 | 预留资产 | 预留数量 |
| --- | --- | --- |
| 限价买 | quote | `limitPrice * originalBaseQty`，向上取整 |
| 限价卖 | base | `originalBaseQty` |
| base 市价买 | quote | `protectionPrice * originalBaseQty`，向上取整 |
| quote 市价买 | quote | `originalQuoteQty` |
| 市价卖 | base | `originalBaseQty` |

市价买不能按“下单瞬间逐档精确计算”的 quote 数量预留。逐档计算只代表当前盘口，
从预留完成到 sequencer 实际执行之间可能被其他订单改变，因此它既可能预留过多，
也可能在更差价格成交时预留不足。

### 9.2 成交时扣减

每笔成交按实际成交价消耗买方 quote reservation 和卖方 base reservation。成交结算
必须使用幂等 reference：

```text
trade:<market>:<walIndex>:<tradeIndex>
```

不能使用事件时间作为唯一幂等键，因为同一时间戳可能对应多笔成交。

### 9.3 终态释放

订单进入终态后，清算消费者释放该 reservation 中尚未消耗的余量：

- 完全成交：释放因限价优于成交价形成的 quote 差价，以及任何最小单位余量。
- IOC/FOK 未成交：释放全部预留。
- 市价深度不足或保护触发：释放未成交部分对应的 quote/base。
- 用户撤单：释放活动限价单剩余数量对应的预留。

释放操作必须由订单终态事件驱动，并使用 `orderID` 作为幂等键。不能在 HTTP handler
中仅凭内存返回值直接解冻，否则进程在 WAL 写入与解冻之间崩溃会产生不可恢复的不一致。

### 9.4 故障处理

撮合和清算采用“先确定撮合事实，再重试外部副作用”：

1. 命令已写入 WAL。
2. 单写者应用命令并产生 deterministic events。
3. outbox 持久化事件。
4. 清算消费者重试结算和释放，直到成功或进入人工处理队列。

撮合失败不能通过反向修改订单簿回滚。若命令不合法，应在撮合前拒绝且不产生任何
订单簿变更；若撮合已提交，则后续只允许幂等重试清算。

## 10. Gateway API

建议请求模型：

```json
{
  "userID": 7,
  "market": "BTC-USDT",
  "side": "BUY",
  "type": "LIMIT",
  "quantity": "0.50000000",
  "quantityUnit": "BASE",
  "price": "50000.000",
  "timeInForce": "GTC",
  "clientOrderID": "my-order-001"
}
```

市价 base quantity：

```json
{
  "userID": 7,
  "market": "BTC-USDT",
  "side": "BUY",
  "type": "MARKET",
  "quantity": "0.50000000",
  "quantityUnit": "BASE",
  "protectionPrice": "52500.000",
  "timeInForce": "IOC"
}
```

市价 quote quantity：

```json
{
  "userID": 7,
  "market": "BTC-USDT",
  "side": "BUY",
  "type": "MARKET",
  "quantity": "10000.000000",
  "quantityUnit": "QUOTE",
  "timeInForce": "IOC"
}
```

Gateway 校验顺序：

1. 用户、市场、side 和 type。
2. 数量单位与 side/type 组合。
3. 价格 tick、数量 lot 和金额精度。
4. 限价单价格、市价单保护价格。
5. `GTC` 不得用于市价单。
6. 订单 ID 和资金预留。
7. 写入 sequencer/WAL。

响应必须返回：

```text
orderID, status, originalQty, filledQty, remainingQty,
averagePrice, terminatedBy, trades
```

`averagePrice` 使用 VWAP：

```text
sum(tradePrice * tradeBaseQty) / sum(tradeBaseQty)
```

不能对每笔成交价做简单算术平均。

## 11. Command、WAL 与重放

WAL 命令至少需要：

```go
type Command struct {
    Version        uint8
    Kind           Kind
    Market         string
    OrderID        OrderID
    UserID         int64
    Type           OrderType
    QuantityUnit   QuantityUnit
    TimeInForce    TimeInForce
    OriginalQty    Quantity
    LimitPrice     Price
    ProtectionPx   Price
    Bid             bool
    AcceptedAt      int64
}
```

约束：

1. 所有影响撮合结果的输入必须编码进命令。
2. 禁止在重放时读取 `time.Now()`、当前 BBO、数据库余额或市场配置动态决定成交。
3. 命令格式需要 bump version，并保留旧版本解码路径或提供显式迁移工具。
4. `walIndex` 是订单在同一市场中的最终顺序依据。
5. FIFO 同价顺序由 sequencer 应用顺序决定，不依赖客户端时间戳比较。
6. Gateway 和 UDS ingress 不决定撮合时间；sequencer 在 WAL append 前分配
   `AcceptedAt`，并保证同一 sequencer 内严格递增。
7. `AcceptedAt` 用于订单显示和该命令产生的所有事件时间，不参与价格时间优先级的排序。

当前实现中，Gateway 和 UDS ingress 可以提交零时间戳命令。唯一 sequencer 在
WAL append 前根据可注入时钟分配严格递增时间，并写入持久化命令。因此首次执行和
WAL 重放使用完全相同的订单、trade 和 order state 事件时间。

## 12. 并发与线性一致性

### 12.1 撮合核心线性化点

单个市场的状态机是 single-writer：

- 所有 place/cancel 命令进入该市场唯一 sequencer。
- sequencer 按 WAL index 顺序应用命令。
- 订单簿变更、trade 事件和 order state 事件在释放 sequencer gate 前完成发布。
- 订单进入活动簿、成交、撤单和价格档位删除都由同一个线性化点排序。

跨市场允许并行，因为 BTC-USDT 和 ETH-USDT 不共享订单簿状态。账户服务仍然是共享
状态，需要使用独立的并发和幂等边界描述它，不能假定不同市场的账户操作天然串行。

### 12.2 当前 Promise 边界

撮合核心可以承诺：

> 针对一个市场，从 WAL 命令序列观察到 same-object history 等价于某个合法的
> 串行订单簿执行。

整个下单 HTTP 请求还包含资金预留、WAL append、撮合和清算，不能仅凭撮合核心的
锁就宣称端到端线性一致。第一阶段明确拆成：

1. 账户 reservation 线性一致性。
2. 单市场撮合状态机线性一致性。
3. 两者通过幂等 reservation、WAL 和 outbox 最终一致。

如果后续要求“下单成功”在网络层也是单个线性一致事务，需要把资金预留和撮合命令
放入同一个分区日志，或者引入带两阶段提交的账户预留协议。该扩展不属于本设计第一批
实现。

### 12.3 Porcupine 验证

撮合核心已建立独立顺序模型，覆盖：

- 限价 GTC、IOC、FOK。
- 市价单多档撮合。
- 撤单、重复订单 ID。
- 并发 `Snapshot()`。
- 价格优先、同价 FIFO、成交序列和最终盘口。

默认压力测试执行 24 个确定性随机历史，每个历史包含 10 个并发 client、61 个操作，
其中最后一笔顺序快照强制校验最终状态。模型使用确定性状态哈希减少 Porcupine 的
状态比较开销；负向控制测试确认不可能历史会返回 `Illegal`。

当前仍只验证单市场内存 Orderbook，不覆盖 WAL、sequencer、账户 reservation 和
清算的端到端历史。

Porcupine 检查之外，WAL 重放还需要独立的 determinism test：

1. 执行同一命令序列得到 snapshot A 和 event log A。
2. 从空状态重放得到 snapshot B 和 event log B。
3. 比较订单、档位、成交量、终态、事件 sequence、价格和数量。

## 13. 性能与测试

### 13.1 性能关注点

- 每次撮合分配的 event DTO 数量。
- `Order` 和 `OrderSnapshot` 的 struct size。
- 多档穿透时的 cache miss 和 treap 删除成本。
- channel 背压对撮合 p99 的影响。
- WAL fsync 与撮合路径是否解耦。
- 大档位数量下的 treap 平衡和 best pointer 查找。
- outbox、清算消费者积压和 reservation 释放延迟。

### 13.2 必测场景

| 场景 | 预期 |
| --- | --- |
| 限价买单价格低于最优 ask | 不成交，进入 bid book |
| 限价单跨多档成交 | 成交价取各 maker 价格，剩余按限价挂单 |
| 同价多订单 | 严格 FIFO |
| 市价单深度充足 | 全部成交，不进入订单簿 |
| 市价单深度不足 | 部分成交，剩余 `EXPIRED/DEPTH_EXHAUSTED` |
| 空盘口市价单 | 零成交，`EXPIRED/DEPTH_EXHAUSTED` |
| 市价单保护价在首档内 | 可成交 |
| 下一档超过保护价 | 当前档成交后停止 |
| quote quantity 买单 | 花费不超过预算，按 lot 向下取整 |
| 限价 IOC | 可成交部分成交，剩余不挂单 |
| 限价 FOK 可全成 | 原子成交全部数量 |
| 限价 FOK 不可全成 | 零成交，零副作用 |
| 市价单部分成交后资金释放 | 只扣实际成交额，剩余 reservation 释放 |
| 撤单与部分成交竞争 | 终态唯一，重复撤单幂等或明确拒绝 |
| WAL 重放 | 状态和事件完全一致 |
| Race Detector | `go test -race ./...` 无竞态 |

### 13.3 测试日志

实现阶段测试记录放在：

```text
docs/testing/YYYY-MM-DD-limit-market-order-design/
```

至少记录：

- `go test -race ./...` 输出。
- build、vet 和单元测试日志。
- `go test -bench . -benchmem` 结果。
- CPU profile、memory profile、GC 次数和 pause。
- 撮合延迟 p50/p95/p99/p999、每笔订单成交笔数和穿档深度。
- HeapAlloc、HeapSys、RSS、page faults 和 allocation rate。
- 与基线相比的性能变化及原因，即使性能没有下降也要记录。

## 14. 实施阶段

### Phase 1：语义修正（已完成）

1. 增加 `OrderType`、`QuantityUnit`、`TimeInForce`、原始量、成交量和剩余量。
2. 修改市价单为 IOC，不再因总深度不足在撮合前整单拒绝。
3. 增加终态 `EXPIRED` 和 `TerminationReason`。
4. 成交事件和订单终态事件携带完整数量字段。
5. 修正 VWAP 日志。

### Phase 2：保护价格与资金（已完成）

1. Gateway 接收并规范化保护价格。
2. 市价买按保护价格预留 quote。
3. 订单终态事件驱动剩余 reservation 释放。
4. 增加深度耗尽、保护触发和部分成交资金测试。

### Phase 3：quote quantity 与有效期（已完成）

1. 实现 quote quantity 市价买。
2. 实现限价 IOC。
3. 实现 limit FOK 预检查。
4. 明确 lot size、price tick 和 quote precision 舍入。

### Phase 4：持久化与形式化验证（已完成）

1. 升级 command codec 和 outbox event codec。
2. 移除撮合路径中的 `time.Now()` 决策，由 sequencer 分配权威命令时间。
3. 增加 WAL replay determinism test。
4. 增加 Porcupine 并发历史检查。
5. 评估用 TLA+ 或 Alloy 描述订单生命周期和 reservation 状态机。

## 15. 验收标准

Phase 1-4 完成后，至少满足：

1. 市价单在任意深度下不会因“盘口不足”而在撮合前被整单拒绝。
2. 市价单部分成交后能准确返回 `originalQty`、`filledQty`、`remainingQty` 和终止原因。
3. 保护价格外不会发生任何成交。
4. 任何终态订单都不会留在订单簿索引。
5. 未成交预留资金最终全部释放，且重复事件不会重复解冻。
6. 同一 WAL 重放得到相同订单簿和事件序列。
7. `go test -race ./...` 通过。
8. 新的性能测试日志、CPU/内存 profile 和瓶颈分析归档到测试目录。
9. quote quantity 成交额不超过预算，并按 base lot 向下取整。
10. FOK 无法全成时不产生成交。
11. Porcupine 检查通过。
12. TLC 对订单生命周期模型报告无错误。
13. Gateway/UDS 不再决定撮合时间，sequencer 分配的时间与 WAL 顺序一致。
