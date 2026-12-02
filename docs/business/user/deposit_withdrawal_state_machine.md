# 充值与提现状态机

## 目标与边界

充值、提现拆成两个独立边界：

- `internal/funding`：持久化资金请求，执行状态机、幂等控制和失败补偿。
- `internal/custody`：可替换的托管适配器，只负责向外部托管方提交请求和查询结果。

账户余额仍由 `internal/account` 管理。资金请求成功不直接修改内存余额，
而是调用账户层的幂等操作：

- 充值完成：按 funding request ID 幂等增加可用余额。
- 提现提交前：按 funding request ID 冻结可用余额。
- 提现完成：消费冻结余额，写入提现流水。
- 提现失败：解冻剩余余额，写入释放流水。

当前没有实现角色权限、KYC/AML、提现地址白名单和人工审核。这些属于接入层
授权策略，不应写入状态机内部。HTTP 路由仍以路径中的 `userID` 为目标，
但网关现在会先验证 JWT/API Key，并拒绝与认证主体不一致的用户 ID，
在接入认证前只能用于本地或受信网络。

## 状态图

```mermaid
stateDiagram-v2
    [*] --> PENDING
    PENDING --> PROCESSING: 托管方已接受
    PENDING --> FAILED: 提交前拒绝，例如余额不足
    PROCESSING --> APPLYING: 托管方确认成功
    PROCESSING --> FAILED: 充值托管失败
    PROCESSING --> COMPENSATING: 提现托管失败
    APPLYING --> COMPLETED: 账户幂等入账/扣款成功
    COMPENSATING --> FAILED: 冻结资金幂等退回成功
    COMPLETED --> [*]
    FAILED --> [*]
```

状态含义：

| 状态 | 含义 |
| --- | --- |
| `PENDING` | 请求已持久化，尚未得到托管方受理结果 |
| `PROCESSING` | 托管方已受理，等待最终结果；提现资金此时已冻结 |
| `APPLYING` | 托管方确认成功，正在执行本地账户入账或提现扣减 |
| `COMPENSATING` | 提现被托管方拒绝，正在退回冻结资金 |
| `COMPLETED` | 托管结果和本地账户变更均已完成 |
| `FAILED` | 终态；提现进入此状态前必须完成解冻补偿 |

## 不变量

1. 一个提现请求最多冻结一份资金，reservation ID 为
   `withdrawal:<funding-request-id>`。
2. `PROCESSING` 的提现必须存在对应 reservation。
3. 托管方确认成功后才允许进入 `APPLYING`。
4. `APPLYING` 使用 funding request ID 作为账户操作幂等键，重复执行不会重复
   充值或扣款。
5. `COMPENSATING` 使用固定补偿引用幂等解冻；解冻未成功前不得进入 `FAILED`。
6. 同一用户、同一请求类型下，`Idempotency-Key` 只能对应一组完全相同的
   币种、数量、网络和提现地址。
7. 状态迁移通过数据库条件更新和事件表记录，终态不可再次迁移。

## 托管适配器

```go
type Adapter interface {
    Name() string
    Submit(ctx context.Context, request Request) (Result, error)
    Status(ctx context.Context, request Request, providerReference string) (Result, error)
}
```

`Submit` 和 `Status` 必须以 `RequestID` / `ProviderReference` 幂等。返回状态只有：

- `PENDING`
- `COMPLETED`
- `FAILED`

`custody.Mock` 是本地实现，默认同步完成。测试可通过 `SetResult` 模拟处理中、
托管拒绝和后续状态变化。接入真实托管方时，只需要实现该接口，不修改
`funding` 状态机。

主程序每 5 秒扫描非终态请求并调用 `Process`，因此进程在
`PROCESSING`、`APPLYING` 或 `COMPENSATING` 崩溃后可以继续推进。账户层和状态
层之间存在跨事务窗口，重复处理依靠两层各自的幂等键收敛。

## HTTP 接口

创建充值：

```sh
curl -X POST http://localhost:3002/users/1/deposits \
  -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: deposit-20261202-1' \
  -d '{"currency":"USDT","amount":"1000","network":"MOCK"}'
```

新的 `/deposits` 和 `/withdrawals` 接口要求 `Idempotency-Key` 请求头；缺少时
直接返回 `400`。旧充值接口保留无 header 的兼容行为。

创建提现：

```sh
curl -X POST http://localhost:3002/users/1/withdrawals \
  -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: withdrawal-20261202-1' \
  -d '{"currency":"USDT","amount":"400","network":"MOCK","destination":"mock-wallet-1"}'
```

查询：

```sh
curl -H "Authorization: Bearer $TOKEN" \
  http://localhost:3002/users/1/funding
curl -H "Authorization: Bearer $TOKEN" \
  http://localhost:3002/users/1/funding/<request-id>
```

`POST` 返回 `202 Accepted`，响应中的 `status` 表示当前状态。金额仍使用字符串
表示最小单位的整数，避免 JSON 浮点精度丢失。

旧的 `/users/:userID/accounts/:currency/deposit` 保留兼容：请求内部走相同的
充值状态机；同步完成时返回余额，仍需异步处理时返回 `202` 和 funding request。

## 鉴权与授权

网关在进入 handler 前完成以下校验：

- 当前主体只能操作自己的资金请求。
- 充值需要 `account:deposit`，提现需要 `account:withdraw`，查询需要
  `account:read`。
- JWT 和 API Key 每次请求都会重新检查用户是否处于 `ACTIVE` 状态。

仍需在后续阶段补充：

- 提现二次认证、角色审批或风险等级限制。
- 托管回调是否携带可信签名和重放保护。
- 管理端补偿、人工重试是否需要独立权限。

这些策略不应直接修改 `Status`，而应通过独立的授权/风控端口决定是否允许创建
请求或调用 `Process`。
