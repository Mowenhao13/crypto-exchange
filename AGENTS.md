本项目是golang搭建的加密货币交易所课程项目

当前目标：逐步理解教学demo的基础设计逻辑 将demo逐步拓展为支持多品种，高并发流量的分布式撮合系统

## 拓展准则

### 线性一致性

参考文件：`~/projects/6.5840/docs/labs/zh/linearability-faq.html`

检查器：Porcupine
形式化证明：AWS 如何使用形式化方法（https://assets.amazon.science/67/f9/92733d574c11ba1a11bd08bfb8ae/how-amazon-web-services-uses-formal-methods.pdf）

## 开发规范

针对撮合引擎这类对低延迟、并发安全、状态一致性要求极高的系统，并且是单人同时开发多个功能并进行测试
采用Trunk-Based Development（主干开发）变体 结合 Feature Branch + Staging 验证机制。

规定 `~/projects/crypto-exchange-worktrees` 为开发工作树目录

### 测试规范

每一次测试都需要记录日志 存储到对应的位置 记录每一次系统出现的性能瓶颈与出现的崩溃问题 记录每次测试时的内存占用 GC回收稳定性 内存占用等指标

系统压力指标：内存碎片，CPU消耗，索引负担

每次测试都要记录性能相关指标 不管性能是否下降 性能下降时需要分析可能导致的原因

NASDAQ ITCH 全链路测试默认只运行一轮完整文件：必须从文件起点读到 EOF，结束后执行
清理并停止，不得默认从头循环。需要多轮、循环或持续重放时，必须显式传入
`-loop=true`，并在测试记录中注明轮数、预计时长和循环原因。

### 分支规划

- main（生产/稳定主干）：永远保持可运行、可测试的状态。只有通过完整集成测试的代码才能合并到这里。

- staging（集成/测试环境）：用于联调、基准测试（Benchmark）和性能压测的预发布分支。

- feat/<feature-name>（短期功能分支）：从 main 切出，专为某个独立功能（如：feat/orderbook-l2-snapshot、feat/wal-persistence）服务。

### 多任务并行与防干扰工作流

1. 独立工作树

2. 测试
- 单元测试/局部压测：直接在各自的 feat/* 分支本地运行（go test -v -race ./...）。
- 集成测试/全链路压测：将需要测试的功能依次或合并推送到 staging 分支。staging 专门用来跑高并发压测脚本或接入下游网关联调。

## 分层架构

1. 接入层（Gateway / Router）：负责处理 REST API、WebSocket、gRPC 或 FIX 协议的请求接入、鉴权与限流

2. 交易路由与排序层（Sequencer / Router）：负责将不同交易对（如 BTC-USDT, ETH-USDT）的订单分发到对应的单线程撮合队列中。

3. 核心撮合层（Matching Core / Engine）：纯内存运行，采用单线程串行化/单写者原则（Single-Writer Principle），维护订单簿（OrderBook），执行价格-时间优先（FIFO）算法。

4. 持久化与结算层（Persistence & Clearing）：异步处理成交回报（Trade Events）、账户资产清算、落盘（WAL / 数据库）。

## Agent 运维入口

Grafana、NASDAQ replay、监控启动、dashboard 修改和指标速查见：

```text
docs/agent-guides/grafana-nasdaq-replay.md
```
