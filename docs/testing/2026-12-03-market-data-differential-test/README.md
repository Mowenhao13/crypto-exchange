# Orderbook / MarketData Differential Test

## Purpose

验证 `Orderbook` 的权威盘口与 `Aggregator` 根据事件流构建的行情盘口在长期随机操作下保持一致。

虽然两者使用不同的具体结构：

- `Orderbook`：`priceTree + Limit + FIFO *Order`
- `Aggregator`：`priceBook + restingOrder index`

但对外语义必须一致。

## Test Design

每个 seed 执行 2,000 个确定性随机操作：

- 55%：限价单，可能直接成交或剩余挂单。
- 20%：撤销一个仍活动的订单。
- 25%：IOC 市价单。

每执行一个操作后：

1. 立即消费该操作产生的全部 SPSC 撮合事件。
2. 按原始事件顺序调用 `Aggregator.Apply`。
3. 从真实 `Orderbook` 获取全量买盘和卖盘。
4. 按价格档聚合每个订单剩余数量。
5. 比较完整 Top-100 盘口、最优买卖价、事件序号和 ticker。

最终再使用 `Orderbook.TradesSnapshot()` 与聚合器 ticker 做一次完整成交历史校验。

测试文件：

- `source/backend-final/internal/marketdata/orderbook_differential_test.go`

## Seeds And Coverage

| Seed | Limit orders | Market orders | Cancels | Trades | Events applied |
|---:|---:|---:|---:|---:|---:|
| 7 | 1,089 | 531 | 319 | 828 | 5,215 |
| 42 | 1,085 | 514 | 337 | 795 | 5,125 |
| 20,261,203 | 1,069 | 512 | 352 | 772 | 5,058 |
| Total | 3,243 | 1,557 | 1,008 | 2,395 | 15,398 |

每步都覆盖：

- 买盘价格从高到低。
- 卖盘价格从低到高。
- 同价订单聚合数量。
- 部分成交后的剩余数量。
- 订单完成后的价格档删除。
- 撤单后的价格档删除。
- 最优价变化。
- 最新价、开高低、成交量和成交额。
- 聚合器事件序号。

## Results

- Differential test: PASS
- Race Detector: PASS
- Full test suite: PASS
- Full `go test -race -v -count=1 ./...`: PASS
- Market-data coverage: 88.1%
- Differential test duration under race: about 0.31s

## Resource Usage

- Full race run: 52.43s wall time, 224% average CPU, 246,728 KiB max RSS
- Differential test process: 1.58s wall time, 41,608 KiB max RSS

初始版本每步调用 `Orderbook.TradesSnapshot()`，共产生约 400 MiB 临时分配。优化后改为随成交事件增量维护期望 ticker，只在测试结束读取一次完整成交历史：

- Allocation before: about 409.7 MiB
- Allocation after: about 16.8 MiB
- Reused test time under race: about 2.45s -> 0.31s

当前 CPU 和 heap profile 主要反映 Race Detector 与快照比较开销，不是生产路径基准。

## Semantics Checked

- `ACCEPTED` 不进入行情盘口。
- `OPEN` 和 `PARTIALLY_FILLED` 的剩余量正确进入对应价格档。
- `FILLED`、`CANCELED` 和 `EXPIRED` 正确移除活动索引。
- 限价单穿价成交后，剩余量正确挂入盘口。
- 市价单多档成交后，maker 档位和 ticker 同步更新。
- `Sequence` 与最后应用的撮合事件一致。

## Logs

- `differential-tests.log`: 三组随机序列的详细覆盖率与结果。
- `differential-resource-usage.log`: 差分测试 CPU、RSS、page fault。
- `race-tests.log`: 全量 Race Detector。
- `race-resource-usage.log`: 全量 race 资源占用。
- `all-tests.log`: 全量普通测试。
- `coverage.log`: 行情包覆盖率。
- `go-vet.log` / `build.log`: 静态检查和构建。
- `profiles/`: CPU/heap profile 与 top 输出。

## Limitations

- 当前差分测试固定为单市场 `ETH-USDT`，多市场并行一致性由独立锁测试覆盖。
- 随机价格范围较小，但会反复删除和重建最优档。
- 未覆盖 quote-quantity 市价买、FOK、IOC 限价单和撮合保护价的全部组合。
- 测试直接调用 Orderbook 方法并消费同步产生的 SPSC 事件，不覆盖网关网络接入延迟。
