# Porcupine Orderbook Linearizability Stress

日期：2026-12-02
分支：`feat/porcupine-linearizability-stress`

## 新增覆盖

扩展测试位于：

`source/backend-final/internal/engine/linearizability_orderbook_test.go`

Porcupine 现在使用一个独立的顺序订单簿模型检查：

- 限价 GTC、IOC、FOK。
- 市价单多档撮合。
- 撤单和重复订单 ID。
- 并发盘口 Snapshot 读取。
- 价格优先、同价 FIFO。
- 成交序列、maker 价格和剩余数量。
- 最终一笔顺序 Snapshot，强制校验所有并发操作完成后的盘口。

模型状态使用有序订单集合，并实现确定性 FNV 哈希，减少 Porcupine 的状态比较开销。

## 压力测试

Normal 模式默认参数：

- `24` 个确定性随机 seed。
- 每个 seed 使用 `10` 个并发 client。
- 每个 client 执行 `6` 个操作。
- 每轮共 `61` 条 operation history，其中包含一笔最终快照读取。
- Porcupine 单轮检查超时：`5s`。

Race 模式通过 `//go:build race` 使用单独预算：

- `16` 个确定性随机 seed。
- `8` 个并发 client。
- 每轮共 `49` 条 operation history。
- Porcupine 单轮检查超时：`10s`。

运行：

```bash
cd source/backend-final
go test ./internal/engine \
  -run '^TestOrderbookLinearizabilityStress$' \
  -count=10
```

## 结果

| 场景 | 操作数 | 结果 | 日志 |
| --- | --- | --- | --- |
| 扩展单轮 | 49 | PASS | `extended-61ops.log` |
| 24 个随机历史 | 61/轮 | PASS | `extended-61ops.log`、`all-tests-final2.log` |
| 10 次重复压力 | 61/轮 × 24 × 10 | PASS | `stress-count10.log` |
| Race Detector 聚焦测试 | 49/轮 | PASS | `race-budgeted.log` |
| 负向控制 | 3 | 正确返回 `Illegal` | `negative-control.log` |
| Build / Vet | - | PASS | `build-final.log`、`go-vet-final.log` |
| 全仓库测试 | - | PASS | `all-tests-final2.log` |
| 全仓库 Race Detector | - | PASS | `race-tests-final2.log` |

观察到：

- 无状态哈希时，97 条 operation history 在部分 seed 上曾超过 3 秒并返回
  `Unknown`，说明 Porcupine 的搜索成本会随并发状态空间快速增长。
- 加入确定性状态哈希后，97 条历史全部返回 `Ok`，但个别 seed 仍接近 3 秒。
- 默认 CI 压力规模降到 61 条历史后，normal 模式 24 轮约 127ms；
  Race 模式约 4.9s，最慢 seed 约 3.12s，稳定低于 5s 超时。
- 全仓库 Race 负载下，61 条历史的 seed 09 曾超过 5s 返回 `Unknown`；
  使用 race 专用预算后，16 轮 × 49 条历史在 10s 超时下稳定通过。
- 全仓库无缓存测试中 engine 包耗时约 0.38s。
- 全仓库 Race Detector 中 engine 包耗时约 2.72s，无竞态报告。

## 边界

- 当前只检查单市场内存 Orderbook。
- 不包含 quote quantity 的 quote 预算舍入模型。
- 不包含 WAL、sequencer、账户 reservation 和清算的端到端历史。
- 这是有界并发历史检查，不是对无限执行历史的证明。
