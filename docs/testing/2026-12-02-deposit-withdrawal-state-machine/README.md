# 充值/提现状态机初始测试

此目录保留第一次 funding 基准和 profile，用于对比 `custody.Mock.Status`
优化前后的差异。

首次基准：

```text
BenchmarkDepositCompleted-32  20000  169750 ns/op  2273 B/op  11 allocs/op
```

CPU profile 显示 `custody.Mock.Status` 遍历全部历史结果，累计 CPU 占
`90.26%`。后续增加 provider reference 索引并重新测试。最终结论和完整验证见：

`docs/testing/2026-12-03-deposit-withdrawal-state-machine/README.md`
