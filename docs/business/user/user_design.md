# 用户与账户部分设计

## 架构分层

```
[ 用户 / API 客户端 ]
         │
         ▼ (HTTPS / WSS + JWT / API签名验签)
 ┌──────────────────────────────────────┐
 │          API 网关 / 接入层            │  <── 负责用户登录鉴权、限流、API Key 签名验证
 └──────────────────┬───────────────────┘
                    │
                    ▼ (预校验资产 / 扣减可用资金)
 ┌──────────────────────────────────────┐
 │         账户与风控服务 (Account)       │  <── 管理用户多表、资产冻结、持仓与风控检查
 └──────────────────┬───────────────────┘
                    │ (投递带有 user_id 的合法订单)
                    ▼
 ┌──────────────────────────────────────┐
 │       Go 撮合引擎核心 (OrderBook)     │  <── 纯内存运行（只认 user_id 和 纯数字 ID，不查库）
 └──────────────────────────────────────┘
```

## 数据库多表设计

用户主表 users

```sql
CREATE TABLE users (
    user_id BIGINT PRIMARY KEY,               -- 分布式雪花 ID
    username VARCHAR(64) UNIQUE NOT NULL,     -- 用户名
    email VARCHAR(128) UNIQUE NOT NULL,       -- 邮箱
    password_hash VARCHAR(255) NOT NULL,      -- Argon2 / Bcrypt 加密
    status TINYINT NOT NULL DEFAULT 1,        -- 1: 正常, 2: 冻结
    created_at BIGINT NOT NULL
);
```

用户资产与多币种账户表 (user_assets)

```sql
CREATE TABLE user_assets (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    user_id BIGINT NOT NULL,
    currency VARCHAR(16) NOT NULL,            -- 币种 (BTC, USDT, ETH)
    available DECIMAL(36, 18) NOT NULL,       -- 可用余额
    frozen DECIMAL(36, 18) NOT NULL,          -- 挂单冻结余额
    updated_at BIGINT NOT NULL,
    UNIQUE KEY uk_user_currency (user_id, currency)
);
```

## 用户下单与资产冻结的闭环流程（关键交互）

1. 前端/API 发起限价买单：用户 A 提交“用 10,000 USDT 买入 1 BTC”。
2. 网关与账户服务预校验（Pre-trade Check）：
- 网关通过 JWT 或 API Key 识别出 user_id = 8888
- 账户服务检查数据库：用户 A 的 USDT available >= 10000
- WAL
- 原子扣减：在数据库中执行 UPDATE user_assets SET available = available - 10000, frozen = frozen + 10000 WHERE user_id = 8888 AND currency = 'USDT'。若扣减成功，说明资产充足
3. 投递到撮合核心：
账户服务生成一个带有 user_id: 8888 的标准订单结构体，推入你的 Go 撮合引擎无锁队列。
4. 撮合与异步结算：
- 撮合引擎在内存中撮合成功，吐出 Match 事件。
- 清算 Worker 异步消费该事件：将买方的冻结 USDT 正式扣除划给卖方，将买方对应的 BTC 可用余额增加。

## 微服务架构设计

参考 `micro_service_user.md`

## 用户与订单深度绑定

1. 内存中的直接绑定（指针与 ID 映射）
2. 下单前的“资产与身份”绑定校验
在订单真正进入撮合核心前，系统必须将“用户账户资产”与“订单需求”进行绑定锁定：
- 风控与资产服务：收到用户的下单请求时，系统拿着 user_id 去资产中心检查该用户的可用余额（如 USDT）是否足够。
- 原子冻结：通过数据库或 Redis 扣减可用余额并增加冻结余额。只有绑定成功，才会赋予该订单一个合法的 order_id 并投递给撮合引擎。
3. 撮合成功后的事件携带（Event Propagation）

