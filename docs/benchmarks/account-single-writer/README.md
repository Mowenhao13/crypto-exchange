# Account Single-Writer Batching

This change removes application-level `user_assets` row-lock contention from
the complete account path while retaining every financial mutation:
reservation, release, settlement, deposit, withdrawal, and idempotency checks.

The reference analysis in the main checkout is named
`docs/benchmarks/database_rowlock.md` (the request used the `rowblock` spelling).
It is currently an untracked local document there, so this directory records the
implementation and reproducible verification independently.

## Execution Model

`AccountBatchStore` is a bounded MPSC ingress followed by one MySQL writer
goroutine. The writer drains commands up to a configurable batch size and runs
them in FIFO order inside one transaction. Each command keeps the existing SQL
and domain transition.

The important properties are:

- Only one account transaction can mutate `user_assets` at a time, so concurrent
  requests for the same hot account cannot queue on the same InnoDB row.
- A business rejection is isolated to its command; an infrastructure error
  aborts the whole batch, so partially committed account state is impossible.
- `SettleTrade` still locks both reservations and all affected asset rows in
  sorted order. The lock order is retained for compatibility and crash safety;
  the single writer removes competing lock owners.
- Fully consumed reservations are deleted in the same settlement transaction.
  The separate release of an already fully consumed reservation was redundant.
- The gateway's synchronous settlement is marked in a bounded settlement cache.
  The outbox clearing consumer skips already settled events but remains the
  recovery path after a crash. This removes the normal duplicate settlement
  without removing crash recovery.
- The soak account bypass has been removed. Full-flow benchmarks always execute
  account reservation and clearing.

`EXCHANGE_ASYNC_ACCOUNT_CLEARING=true` makes the matching response independent
of the account transaction while the durable outbox consumer performs clearing.
The default remains synchronous for API compatibility; the soak example enables
the asynchronous full-flow mode.

## Configuration

```text
EXCHANGE_ACCOUNT_BATCH_QUEUE_DEPTH=65536
EXCHANGE_ACCOUNT_BATCH_SIZE=512
EXCHANGE_ACCOUNT_BATCH_DELAY=250us
EXCHANGE_ACCOUNT_BATCH_TIMEOUT=10s
EXCHANGE_ASYNC_ACCOUNT_CLEARING=true
```

The defaults are conservative and are also used when the environment variables
are absent. `EXCHANGE_ACCOUNT_BATCH_DELAY` is the maximum coalescing wait, not a
fixed per-request delay.

## Verification

Non-integration tests, including the race detector:

```text
go test -race ./...
```

The isolated MySQL integration suite was run against a dedicated database, not
the running service database:

```text
go test -tags integration -count=1 ./internal/storage/mysql
```

The row-lock integration test starts 200 simultaneous reservations against one
account with 50 available units. It observed 50 successful reservations, a
maximum batch of 128 commands, and `Innodb_row_lock_waits` delta `0`.

## MySQL Benchmark

Environment:

```text
MySQL 8.0.46
QEMU virtual CPU, 32 logical CPUs
go1.26.0 linux/amd64
64 concurrent hot-account workers
```

Command:

```text
go test -tags integration -run '^$' \
  -bench '^BenchmarkAccount(HotAccountReserve|TradeSettlement)$' \
  -benchtime=2s -count=1 ./internal/storage/mysql
```

Representative output:

```text
BenchmarkAccountHotAccountReserve/legacy-dao-32         636   4819504 ns/op   635.0 row_lock_waits
BenchmarkAccountHotAccountReserve/single-writer-batch-32 991   2754658 ns/op    16.00 account_batches    64.00 max_batch    0 row_lock_waits
BenchmarkAccountTradeSettlement/legacy-dao-32            196  11830738 ns/op       0 row_lock_waits
BenchmarkAccountTradeSettlement/single-writer-batch-32   261   9306299 ns/op       0 row_lock_waits    1.000 settlement_batches    261.0 trades
```

For the hot-account reservation case, the legacy path took about 4.82 ms per
reservation and recorded 635 lock waits. The single-writer path took about
2.75 ms per reservation and recorded zero lock waits while coalescing 64
commands per batch.

For settlement, the benchmark prepares one independent reservation pair per
trade. The legacy loop performs 196 settlements in about 11.8 ms; the batched
clearing call performs 261 settlements in about 9.3 ms as one database batch.

The benchmark is intentionally a same-account stress case. It does not claim
that MySQL fsync and statement work disappear; it isolates and removes the
application-level row-lock contention that previously capped QPS.

## Operational Signals

Prometheus now exposes:

```text
crypto_exchange_account_queue_depth
crypto_exchange_account_queue_capacity
crypto_exchange_account_batches
crypto_exchange_account_commands
crypto_exchange_account_domain_errors
crypto_exchange_account_failed_batches
crypto_exchange_account_batch_max_records
crypto_exchange_account_batch_duration_seconds
crypto_exchange_account_batch_max_duration_seconds
```

Use `Innodb_row_lock_waits` and
`performance_schema.data_lock_waits` alongside the account queue and batch
metrics. An increasing account queue with flat batch count indicates the
single writer is the bottleneck; failed batches indicate an infrastructure
error rather than a business rejection.

No systemd unit or currently running exchange binary was restarted as part of
this implementation.
