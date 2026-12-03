# Crypto exchange from scratch
Build your own crypto-exchange from scratch series

All LIVE recordings can be found on this my YouTube channel.

We are building a complete working crypto exchange from a blank page.
matching engine
orderbooks
frontend

The main goal is to trade ERC20 tokens from our Ganache sandboxed environment.

## Backend layout

```text
cmd/exchange           # current integrated demo entry point
internal/account       # exact balances, reservations, settlement, and ledger
internal/auth          # JWT sessions, API keys, permissions, and active-user checks
internal/custody       # replaceable custody adapter and local mock provider
internal/engine        # in-memory order book and matching core
internal/funding       # deposit/withdrawal request state machine and recovery
internal/gateway/http  # REST API and exchange orchestration
internal/privatedata   # authenticated per-user private WebSocket data
internal/messaging/kafka # TradeEvent dispatcher, consumers, DLQ, lag monitor
internal/simulator     # HTTP client, market maker, and load-driving demo tools
internal/storage/clickhouse # market_trades batch writer over ClickHouse HTTP
internal/storage/mysql # user/account DAOs and sharded user_trades writer
internal/user          # registration, password hashing, and user status
```

User and account domains are implemented in-process first so their state
invariants can be tested before service boundaries are introduced. Account
balances use integer minor units; reservation and settlement references make
balance mutations retry-safe. Each `Balance` owns its mutex and exposes atomic
`Freeze`, `Unfreeze`, and `DeductFrozen` transitions.

## Authentication, users, and accounts

```sh
export AUTH_SIGNING_KEY="$(openssl rand -hex 32)"

curl -X POST http://localhost:3002/users \
  -H 'Content-Type: application/json' \
  -d '{"username":"trader","email":"trader@example.com","password":"correct-horse"}'

curl -X POST http://localhost:3002/auth/login \
  -H 'Content-Type: application/json' \
  -d '{"username":"trader","password":"correct-horse"}'

TOKEN='<accessToken from /auth/login>'

curl -X POST http://localhost:3002/users/1/accounts/usdt/deposit \
  -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"amount":"1000000"}'

curl -H "Authorization: Bearer $TOKEN" \
  http://localhost:3002/users/1/accounts

curl -X POST http://localhost:3002/users/1/deposits \
  -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: deposit-1' \
  -d '{"currency":"USDT","amount":"1000000","network":"MOCK"}'

curl -X POST http://localhost:3002/users/1/withdrawals \
  -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: withdrawal-1' \
  -d '{"currency":"USDT","amount":"250000","network":"MOCK","destination":"mock-wallet-1"}'

curl -H "Authorization: Bearer $TOKEN" \
  http://localhost:3002/users/1/funding

curl -X POST http://localhost:3002/api-keys \
  -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"name":"market-maker","permissions":["account:read","order:read","order:write"]}'

API_KEY='<secret from POST /api-keys>'

curl -X DELETE http://localhost:3002/order/123 \
  -H "X-API-Key: $API_KEY"
```

`amount` is a string expressed in the asset's smallest unit. HTTP amounts are
encoded as strings so clients do not lose precision. Deposit and withdrawal
requests use a persisted state machine, idempotency keys, and a replaceable
custody adapter. The legacy deposit endpoint remains as a compatibility wrapper
around the same state machine. All funding routes require JWT or API key
authentication. See `docs/business/user/deposit_withdrawal_state_machine.md`.
Limit and market orders freeze the required base or quote asset before matching.
Market orders are immediate-or-cancel: available depth is consumed, then any
remainder expires and its unused reservation is released. Market orders use a
default 500 bps protection price unless the request supplies an explicit
`ProtectionPrice`. Market buys can use `"QuantityUnit": "QUOTE"` to spend a quote
budget. Limit orders support `GTC`, `IOC`, and `FOK` through `"TimeInForce"`.
Canceling an order removes it from the book and unfreezes its remaining
reservation.

### Sessions and API keys

`POST /auth/login` issues a 15-minute HS256 JWT by default. Set
`AUTH_TOKEN_TTL=30m` or another positive Go duration to change it. The signing
key is mandatory and must contain at least 32 characters:

```sh
export AUTH_SIGNING_KEY="$(openssl rand -hex 32)"
```

Private routes accept either:

- `Authorization: Bearer <JWT>` for a logged-in user session.
- `X-API-Key: <api key secret>` for a machine client.

API key secrets are generated with `crypto/rand`, returned once, and stored only
as SHA-256 digests. API key management requires a login session and the
`api-key:manage` permission. API keys can be restricted to:

- `account:read`
- `account:deposit`
- `account:withdraw`
- `order:read`
- `order:write`

An omitted `permissions` field grants all API-key permissions. Account, funding,
and order routes re-check the user's current `ACTIVE` status on every request,
so an existing JWT or API key stops working immediately after the user is
frozen.

The authenticated principal is authoritative. A request body or path containing
another user's ID is rejected with `403`; clients do not need to send `UserID`
when placing orders.

### Private WebSocket data

`GET /ws/private` streams only the authenticated user's order, trade, balance,
and withdrawal updates:

```js
const topics = "orders,trades,balances,withdrawals";
const socket = new WebSocket(
  `ws://localhost:3002/ws/private?access_token=${encodeURIComponent(token)}&topics=${topics}`
);
```

Machine clients should prefer `Authorization: Bearer <JWT>` or
`X-API-Key: <secret>` headers. Order and trade topics require `order:read`;
balance and withdrawal topics require `account:read`. The first message is
`ready`, followed by typed `order`, `trade`, `balance`, and `withdrawal`
messages. Each connection has a bounded buffer; a slow client is disconnected
instead of blocking matching, clearing, or other users.

See `docs/architecture/private_data_websocket/design.md` for the protocol,
ordering, and current limitations.

The matching core now uses intrusive FIFO order lists, a price treap, cached
side volumes, crossing limit-order matching, fixed-slot order pools, explicit
order quantities and lifecycle status, limit IOC/FOK, quote quantity market
buys, price ticks, base lots, and protected market orders. The order lifecycle is
also checked with Porcupine histories and a TLA+ model under
`docs/architecture/engine/order-lifecycle/`. See
`docs/business/orderbook/orderbook.md` and
`docs/business/orderbook/limit_and_market.md` for the designs and measured
tradeoffs.

Order IDs use a 63-bit Snowflake layout allocated by `OrderIDSequencer`.
Every exchange process must use a unique node ID:

```sh
SEQUENCER_NODE_ID=0 make run
```

The allowed range is `0..1023`. Order IDs are serialized as JSON strings to
avoid loss of precision in JavaScript clients.

The matching core uses one fixed-capacity `OrderPool` shard per market for GTC
limit orders that may rest on the book. Market and IOC/FOK orders bypass the
pool because they are terminal and do not benefit from slot reuse. The default
is 65,536 orders per market and can be set explicitly:

```sh
EXCHANGE_ORDER_POOL_CAPACITY=65536 SEQUENCER_NODE_ID=0 make run
```

Pool exhaustion is a bounded-admission failure and returns HTTP `429`; the
matching path never grows the pool implicitly. Keep the configured capacity
stable across restart and WAL replay because it is part of deterministic
admission behavior.

## Trade event persistence

Trade events are persisted after local WAL/outbox durability and must not block
the matching core on database I/O:

```text
engine event queue
  -> local outbox
  -> Kafka dispatcher (bounded local queue)
  -> trade-events topic
       -> trade-events-clickhouse-v1 -> market_trades
       -> trade-events-mysql-v1      -> user_trades (Maker + Taker)
```

Load the local environment before starting the application:

```sh
set -a
source /etc/crypto-exchange/mysql.env
source /etc/crypto-exchange/clickhouse.env
source /etc/crypto-exchange/kafka.env
export AUTH_SIGNING_KEY="$(openssl rand -hex 32)"
set +a
make run
```

The built-in simulator only starts when credentials are configured. Create an
API key through the HTTP API, then set either `EXCHANGE_API_KEY` or
`EXCHANGE_ACCESS_TOKEN`.

The topic, consumer group, retry, DLQ, and lag-monitor configuration is under
`deploy/kafka/`. See:

- `docs/architecture/messaging/trade-event-pipeline.md`
- `docs/architecture/messaging/kafka-single-node-deployment.md`

## Commands

```sh
make build
make test
make test-integration-messaging
make kafka-topics
make reconcile-trades
make run
```

MySQL integration tests acquire a process-wide named lock so two worktrees
cannot reset the same schema at once. Prefer a separate schema per worktree and
provide it through `EXCHANGE_MYSQL_DSN`; the lock only protects callers using the
updated test suite.

## Pool benchmarks

```sh
./scripts/bench-pools.sh
GOMAXPROCS=64 go test ./internal/engine \
  -run '^$' \
  -bench 'Benchmark(OrderPool|SyncOrderPool)Parallel' \
  -benchmem
```

Large production-path runs use bounded workers instead of one goroutine per
request:

```sh
go run ./cmd/sequencerbench \
  -requests 5000000 \
  -markets 2 \
  -concurrency 8192 \
  -max-in-flight 32768 \
  -request-queue-depth 262144
```

The output separates `sequencer_rejected_in_flight` from
`sequencer_rejected_ingress_full` so overload causes remain visible.

The full script writes race, allocation, GC, latency, `perf`, `goperf`, and
`strace` logs under `docs/testing/2026-11-30-orderbook-pools/`.

## Market storage benchmarks

MySQL and ClickHouse can be compared with the same generated market data:

```sh
ROWS=20000000 make bench-mysql-market
ROWS=20000000 make bench-clickhouse-market
```

MySQL keeps the covering index used by the aggregate query and records data,
index, load, and query metrics. ClickHouse uses the production
`market_trades` partition and sorting layout.
