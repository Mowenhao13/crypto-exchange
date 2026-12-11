# Sharded Unified Apply (Plan A Phase 1)

## Goal

Preserve the single global command WAL order while removing the global
`unifiedMu` hold from orderbook matching. The first phase parallelizes market
matching and keeps account preparation/finalization ordered.

## Design

```text
Command WAL (global order)
        |
        +--> Account Prepare (global WAL order, short reservation)
        |
        +--> Market match shards (hash by market, parallel)
        |
        +--> Account Finalize (global WAL order, settlement/release)
```

- `EXCHANGE_SEQUENCER_SHARDED_APPLY=true` enables the staged path.
- `EXCHANGE_SEQUENCER_APPLY_SHARDS` selects the fixed market worker count.
- Multiple account transactions may be prepared speculatively, but they are
  finalized in command-index order.
- A successful reservation remains valid while earlier commands finalize
  because finalization only releases reserved funds or credits balances; it
  does not reduce available funds.
- If speculative preparation is rejected, the batch stops speculative work and
  retries commands in WAL order at the finalization point.
- Each market match worker captures whether its own order remained open
  immediately after that command. This prevents a later match from making an
  earlier command release a reservation prematurely.
- `Market` queues stay bounded and dynamically allocated; the account store
  releases its snapshot barrier only after the command is finalized.

## Configuration

```text
EXCHANGE_SEQUENCER_SEQUENTIAL_APPLY=true
EXCHANGE_SEQUENCER_SHARDED_APPLY=true
EXCHANGE_SEQUENCER_APPLY_SHARDS=16
```

`SEQUENTIAL_APPLY` remains the fallback when the account backend does not
implement pipelined transactions. The current durable account store implements
it; the in-memory test store falls back to the sequential path.

## Current Validation

Environment: 16 vCPU, one-user NASDAQ soak, batch `512/512`.

| Target | Actual commands/s | Run-average commands/s | Exchange RSS | CPU | UDS p99 | Projection lag |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 150K | 149.4K | 149.0K | 1.97 GiB | 3.15 cores | 49.9 ms | ~92 ms |
| 180K (16 shards) | 175.7K | 175.1K | 2.02 GiB | 3.64 cores | 49.8 ms | ~136 ms |
| 250K | 203.6K | 199.3K | 2.09 GiB | 4.17 cores | 49.6 ms | ~140 ms |
| 350K | 209.1K | 209.8K | 2.02 GiB | 4.26 cores | 49.3 ms | ~114 ms |

The 350K short-stage sample peaked at `212.5K` actual commands/s. Errors and
projection failures remained 0.

## Remaining Ceiling

The current phase still keeps account Prepare/Finalize on one ordered
coordinator and leaves market-data/outbox consumers partly shared. The observed
plateau is therefore around **200K-210K run-average commands/s**. Reaching
250K+ requires the next stage:

- shard account state and reservations by user/asset group while maintaining
  WAL-index linearizability;
- batch or shard market-data/outbox fanout by market group;
- pipeline WAL batches across the ordered finalizer instead of waiting for the
  complete batch before accepting the next committed batch.

These are separate correctness-sensitive changes; the current phase is the
safe, testable step that removes matching from the global account lock.
