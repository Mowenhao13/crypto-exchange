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
internal/custody       # replaceable custody adapter and local mock provider
internal/engine        # in-memory order book and matching core
internal/funding       # deposit/withdrawal request state machine and recovery
internal/gateway/http  # REST API and exchange orchestration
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

## User and account API

```sh
curl -X POST http://localhost:3002/users \
  -H 'Content-Type: application/json' \
  -d '{"username":"trader","email":"trader@example.com","password":"correct-horse"}'

curl -X POST http://localhost:3002/users/1/accounts/usdt/deposit \
  -H 'Content-Type: application/json' \
  -d '{"amount":"1000000"}'

curl -X POST http://localhost:3002/users/1/deposits \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: deposit-1' \
  -d '{"currency":"USDT","amount":"1000000","network":"MOCK"}'

curl -X POST http://localhost:3002/users/1/withdrawals \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: withdrawal-1' \
  -d '{"currency":"USDT","amount":"250000","network":"MOCK","destination":"mock-wallet-1"}'

curl http://localhost:3002/users/1/funding

curl http://localhost:3002/users/1/accounts

curl -X DELETE 'http://localhost:3002/order/123?userID=1'
```

`amount` is a string expressed in the asset's smallest unit. HTTP amounts are
encoded as strings so clients do not lose precision. Deposit and withdrawal
requests use a persisted state machine, idempotency keys, and a replaceable
custody adapter. The legacy deposit endpoint remains as a compatibility wrapper
around the same state machine. Funding and trade endpoints have no authentication
yet; they must not be exposed to an untrusted network. See
`docs/business/user/deposit_withdrawal_state_machine.md`. Limit and market orders
freeze the required base or quote asset before matching. Market orders are
immediate-or-cancel: available depth is consumed, then any remainder expires and
its unused reservation is released.
Market orders use a default 500 bps protection price unless the request supplies
an explicit `ProtectionPrice`. Market buys can use `"QuantityUnit": "QUOTE"` to
spend a quote budget. Limit orders support `GTC`, `IOC`, and `FOK` through
`"TimeInForce"`. Canceling an order verifies `userID`, removes the order from
the book, and unfreezes its remaining reservation.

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
set +a
make run
```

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

## Pool benchmarks

```sh
./scripts/bench-pools.sh
GOMAXPROCS=64 go test ./internal/engine \
  -run '^$' \
  -bench 'Benchmark(OrderPool|SyncOrderPool)Parallel' \
  -benchmem
```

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
