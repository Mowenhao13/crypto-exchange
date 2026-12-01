# Order Lifecycle TLA+ Model

该模型抽象描述限价单、IOC、FOK 和市价单的状态迁移，使用 TLC 枚举两个订单、
数量上限为 3 的所有可达交错。

验证的不变量：

- `QuantityInvariant`：`filled + remaining = original`。
- `LifecycleInvariant`：活动订单必须有剩余量，完全成交必须剩余为 0。
- `TerminationReasonInvariant`：终态必须携带与状态一致的终止原因。
- `TypeOK`：状态、数量和终止原因均在有限定义域内。

运行：

```sh
curl -fL -o /tmp/tla2tools.jar \
  https://github.com/tlaplus/tlaplus/releases/latest/download/tla2tools.jar

java -XX:+UseParallelGC -cp /tmp/tla2tools.jar \
  tlc2.TLC \
  -config OrderLifecycle.cfg \
  -workers auto \
  OrderLifecycle.tla
```

本次结果：

```text
TLC2 Version 2.19
2176 states generated
625 distinct states found
0 states left on queue
No error has been found
```

日志：`docs/testing/2026-12-01-limit-market-order-design/tla-tlc.log`。

边界：TLC 对有界常量执行穷举模型检查，不等同于无界定理证明。若进入生产阶段，
应把常量扩展到实际订单模型并评估 Apalache、TLAPS 或人工归纳证明。
