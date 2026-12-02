# 充值/提现状态机测试记录

## 测试范围

- 工作树：`/home/halllo-max/projects/crypto-exchange-worktrees/deposit-withdrawal-state-machine`
- 分支：`feat/deposit-withdrawal-state-machine`
- 基线提交：`7f194bb`
- 覆盖：funding 状态迁移、托管适配器、账户幂等入账/扣款/补偿、HTTP
  接口、MySQL 事务、并发幂等、旧充值接口兼容、架构依赖检查。

环境：

- Go `1.26.11`
- Linux `x86_64`
- 32 个逻辑 CPU
- MySQL 本地集成库

## 结果

| 项目 | 结果 | 日志 |
| --- | --- | --- |
| 普通全量测试 | PASS | `all-tests.log` |
| 普通全量资源 | 4.31s / 221,884 KiB max RSS | `all-tests-resource-usage.log` |
| Race Detector 全量测试 | PASS，无 data race | `race-tests.log` |
| Race 全量资源 | 25.64s / 240,172 KiB max RSS | `race-resource-usage.log` |
| MySQL 全量集成 + race | PASS，13.456s | `mysql-integration.log` |
| MySQL 全量集成资源 | 14.64s / 150,776 KiB max RSS | `mysql-integration-resource-usage.log` |
| MySQL race 集成稳定性 | 连续 10 轮 PASS，118.459s | `mysql-integration-stability.log` |
| funding MySQL 集成 + profile | PASS | `mysql-funding-integration-profile.log` |
| funding MySQL profile 资源 | 5.38s / 172,236 KiB max RSS | `mysql-funding-profile-resource-usage.log` |
| `go vet ./...` | PASS | `go-vet.log` |
| 构建 `cmd/exchange` | PASS | `build.log` |
| MySQL 迁移 | PASS | `mysql-migration.log` |

## 基准与优化

基准命令：

```sh
GODEBUG=gctrace=1 go test \
  -run '^$' \
  -bench '^BenchmarkDepositCompleted$' \
  -benchtime=20000x \
  -benchmem \
  -cpuprofile=funding-cpu.pprof \
  -memprofile=funding-mem.pprof \
  ./internal/funding
```

首次测试发现 `custody.Mock.Status` 按 provider reference 遍历全部历史结果，
基准累积 2 万个请求后退化为 O(n²)。该函数在首次 CPU profile 中占累计
`90.26%`，是测试适配器自身的瓶颈。

修复方式：为 mock 增加 `providerReference -> requestID` 索引，`Status`
降为 O(1)，仍从 request result 表读取最新状态。

| 指标 | 优化前 | 优化后 | 变化 |
| --- | ---: | ---: | ---: |
| 延迟 | 169,750 ns/op | 10,012 ns/op | 降低 94.1% |
| 吞吐折算 | 约 5,891 req/s | 约 99,880 req/s | 约 16.95x |
| 分配 | 2,273 B/op | 2,405 B/op | 增加 5.8% |
| 分配次数 | 11 allocs/op | 11 allocs/op | 不变 |
| 基准 wall time | 3.96s | 0.74s | 降低 81.3% |
| 进程最大 RSS | 97,784 KiB | 98,472 KiB | 增加 0.7% |

优化前的完整证据保留在
`docs/testing/2026-12-02-deposit-withdrawal-state-machine/`。

## CPU 热点

优化后 funding CPU profile 样本较小，未再出现单点应用函数主导 CPU。主要成本为：

- runtime 堆扫描、对象移动和 GC。
- funding 内存状态迁移。
- account append-only ledger 写入。

MySQL 集成 profile 受 Race Detector 影响明显：大部分 CPU 位于 race runtime
和 bcrypt 密钥扩展，不应直接外推为生产吞吐。应用侧内存热点为
`FundingDAO.ByIdempotencyKey`，cumulative 约 `8 MiB`，占 race 集成 profile
分配空间 `37.21%`；绝对量仍然较小，后续高并发压测需要继续观察。

## 内存与 GC

- funding 基准执行 2 万次完整同步充值，包含状态持久化、三次状态迁移和账户入账。
- 最终基准触发 10 次 GC。
- GC 前普通堆峰值约 36 MiB，最后一次普通 GC 后存活堆约 24 MiB。
- 强制结束 GC 后存活堆回落到约 0 MiB，未观察到随请求数指数增长的保留内存。
- 每请求多分配约 132 B 来自 mock provider reference 索引，这部分换取了 O(1) 查询，
  当前权衡可接受。

## 集成测试问题

首次两轮 MySQL 全量 profile 测试出现过间歇性重复用户名和用户外键失败。
失败日志保留为：

- `mysql-integration-initial-failure.log`
- `mysql-integration-profile-run-failure.log`

定位重点是测试清理器在连接池上分布执行 session 级
`FOREIGN_KEY_CHECKS`、`TRUNCATE` 和 seed。修复后清理流程固定使用单个
`sqlx.Conn`，恢复外键检查，并在每次 reset 后校验用户数为 3。修复后的全量
集成测试连续 10 轮 race 运行通过。

## 索引与写入负担

新增索引：

- `funding_requests`：idempotency 唯一键、用户时间索引、状态更新时间索引。
- `funding_request_events`：请求 ID + 事件 ID 索引。
- `account_operations`：operation ID 主键、reservation 索引、用户币种索引。

这些索引为幂等检查、用户请求查询和恢复扫描服务，但会增加资金请求写入成本。
当前充值/提现不是撮合热路径，成本可接受。若未来 funding 请求达到很高 TPS，
应考虑：

- 将扫描索引改为 `(status, next_attempt_at)`，避免频繁扫描新状态。
- 按用户或请求 ID 分片。
- 将事件表归档到冷存储，控制索引页和内存页占用。
- 分离幂等查询缓存与权威数据库写入，但不得降低线性一致性保证。

## 结论

- 未发现 data race、重复入账、重复扣款或未补偿提现。
- 并发相同 `Idempotency-Key` 在内存和 MySQL 中均只产生一次资金操作。
- 托管失败、处理中恢复、余额不足拒绝和旧充值接口均有覆盖。
- 当前用户权限尚未设计，HTTP funding 路由仍以路径 `userID` 为目标，不能暴露到
  非受信网络。
