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


## Stage 1 Follow-up: WAL/Apply Pipeline and Batch I/O

The sequencer now commits WAL batches and applies them in separate goroutines:

- `runWAL` encodes/fsyncs the next WAL batch while `runApplyCoordinator` applies
  the previous committed batch;
- `committed` is bounded to four outstanding batches;
- market match work is dispatched once per worker per batch, workers write
  disjoint state positions, and one notification per worker batch replaces
  per-command channel traffic;
- the ordered account finalizer advances as soon as the next WAL position is
  complete, overlapping account finalization with later market matches;
- UDS submissions use one batch completion object and one wait per UDS batch,
  rather than one response channel per command;
- replay `max-inflight-commands` is 16384 and batch delay is 1ms in the high-rate
  soak profile.

Current A/B measurements for a 350K target, 16 apply shards, one user:

| Replay batch | Actual commands/s | Run-average commands/s | RSS | CPU | Batch p99 |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 2048/2048 | 301.5K | 304.5K | 2.32 GiB | 5.06 cores | ~198 ms |
| 3072/3072 | 306.8K | 306.8K | 2.47 GiB | 5.25 cores | ~243 ms |
| 4096/4096 | 304.3K | 306.5K | 2.48 GiB | 5.23 cores | ~244 ms |

The measured current ceiling is about **345K-353K run-average** with one user
at a 500K target, 64 ordered lanes (four per CPU), 2048/2048 replay batches,
16 apply shards, and `max-inflight-commands=16384`:

| Target | Actual command peak | Run-average peak | RSS | CPU | Batch p99 |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 350K | 349.9K | 346.9K | 2.50 GiB | 5.52 cores | ~810 ms |
| 500K | 344.6K | 353.3K | 2.86 GiB | 6.24 cores | ~495 ms |

The 500K stage ended around 345K run-average after the source phase changed;
the stable planning range is therefore **345K-353K**, not the original
350K-450K upper band. Reaching a sustained 400K+ requires the next account/
event fanout iteration rather than more replay lanes.

## Account Batch A/B

The optional `EXCHANGE_SEQUENCER_ACCOUNT_BATCH` path batches reservation
mutations and uses a numeric `order:<uint64>` reservation index. The numeric
index is safe to keep enabled and has a scalar fallback for arbitrary string IDs.

The batch account path was A/B tested but is **disabled by default**:

```text
EXCHANGE_SEQUENCER_ACCOUNT_BATCH=false
```

With the 512-command profile, enabling batch Prepare/Finalize reduced throughput
to roughly 224K, because holding the account memory lock across a large batch
increased pipeline stalls. The scalar staged path remains the safe default;
the batch APIs and tests are retained for the next account-store iteration.

The user-count comparison is intentionally deferred while the environment
remains `EXCHANGE_SOAK_USER_COUNT=1`. Once multiuser account sharding is
enabled, the required comparison points are 64 and 256 users, preferably at a
multiple of the 16 available CPUs.
