# WAL and Outbox Implementation

## Package Layout

```text
internal/persistence/wal
internal/persistence/command
internal/persistence/outbox
internal/persistence/snapshot
internal/persistence/ingest
internal/persistence/filelock
internal/clearing
internal/sequencer
```

`wal` owns the segmented binary log and group commit primitive. `command`
stores matching inputs. `outbox` stores immutable matching events and manages a
durable consumer cursor. `snapshot` persists atomic orderbook images.
`ingest` provides a Unix Domain Socket convergence point for processes that do
not share the WAL process address space. `sequencer` is the live command
collector and market execution router.

## Segment Format

Each record has a fixed 32-byte header:

| Field | Bytes |
|---|---:|
| Magic | 4 |
| Format version | 2 |
| Header size | 2 |
| Payload size | 4 |
| Monotonic index | 8 |
| Append timestamp | 8 |
| CRC32 | 4 |

The CRC covers the first 28 header bytes and the payload. Segment files use a
20-digit first-index prefix and a `.wal` suffix.

`AppendBatch` writes all records in index order. Frames belonging to the same
segment are copied into a reusable contiguous buffer and written with a small
number of file writes, then synced once per touched segment. `GroupWriter`
batches concurrent append requests by count or time window and performs one
`AppendBatch` for the group.

On Linux, data commits for an existing WAL segment use `fdatasync`; segment
creation, directory publication, rotation, truncation, and repair continue to
use full `fsync`. Other platforms fall back to `File.Sync`.

All local goroutines and UDS clients converge on the same `GroupWriter`:

```text
local callers ------+
                    +--> ordered request queue --> single writer --> batched write -> fsync
UDS client A -------+
UDS client B -------+
```

Only the `GroupWriter.run` goroutine calls `Log.AppendBatch`. No client writes a
WAL file directly.

## Directory Ownership Locks

WAL, outbox, and snapshot store initialization creates a non-blocking `flock`
on a lock file in the owned directory:

```text
wal.lock
outbox.lock
snapshot.lock
```

The lock remains held until `Close`. A second process, or a second independent
open in the same process, receives `ErrLocked` instead of racing directory
metadata, cursor files, or snapshot renames. The lock files remain after close;
ownership is represented by the OS lock, not file existence.

The WAL keeps a sparse in-memory offset index with one checkpoint per 256
records. Checkpoints are rebuilt during startup scan. `IterateFrom` seeks to
the closest checkpoint at or before the requested index instead of replaying
every earlier segment.

## Recovery Rules

- A clean EOF ends replay normally.
- A partial header or payload at the end of the last segment is treated as an
  interrupted write and is truncated to the last valid record boundary.
- Invalid magic, version, lengths, non-monotonic indexes, or CRC mismatches are
  reported as corruption. They are never silently truncated.
- Indexes are checked again during replay, so segment rotation cannot hide
  duplicate or out-of-order records.
- Sparse checkpoints are hints only. They are rebuilt from record boundaries
  on every open and are never trusted as the source of truth.
- Once an append or sync fails, the open WAL enters a failed state and must be
  reopened before more writes.

## Command WAL

The command codec contains:

- command kind: limit, market, or cancel
- market
- order ID and user ID
- `qty_lots`, `price_ticks`, and protection price ticks
- `price_scale`, `qty_scale`, `quote_scale`, and `scale_version`
- side
- ingress timestamp

The intended order path is:

```text
HTTP / UDS -> command sequencer -> collect batch -> command WAL append/sync
           -> route to one market worker -> apply under market gate
```

`Journal.ReplayOrderbooks` routes by market and applies commands in WAL index
order. Replaying the same command sequence against empty books reconstructs the
same live order snapshots.

The live `sequencer.Sequencer` is a bounded pipeline:

```text
Submit -> admission -> MPSC ingress ring -> ordering -> ordered batch queue
       -> WAL coalescing/write/sync -> per-market apply -> caller completion
```

The ordering stage assigns `AcceptedAt`; the WAL stage coalesces ordered batches
by both record count and encoded-byte watermark, and never applies before
durability; market workers apply in WAL index order and complete callers
directly. Each market has its own worker and gate. Different markets execute
concurrently. The ingress ring and `MaxInFlight` are both bounded; requests that
exceed either resource fail fast with `ErrOverloaded` instead of entering an
unbounded waiter queue.

## Durable Outbox

The outbox encodes `engine.Event` as a compact binary payload:

- event sequence, market, and kind
- detached order snapshots
- scale metadata
- trade price ticks, quantity lots, quote units, aggressor side, and timestamps

Events are appended with the same WAL durability and CRC guarantees as
commands.

The consumer cursor is stored separately using:

```text
uint64 cursor + CRC32(cursor)
```

Cursor updates are written to a temporary file, synced, atomically renamed, and
the directory is synced. Acknowledgements must be sequential.

Delivery is at least once:

1. Read the next outbox record.
2. Invoke the handler.
3. Persist the cursor only after successful handling.

A crash between steps 2 and 3 can redeliver the record. Database writes,
balances, and market-data publication must therefore be idempotent by outbox
index.

`Drain` handles up to 64 events before advancing the cursor once with
`AckThrough`. This keeps cursor fsync overhead out of the per-event hot path.
Single-record `Ack` remains strict and refuses to skip indexes.

## Database and Clearing Consumer

The Gateway starts one clearing consumer for each market outbox. The worker:

1. Reads the next durable outbox record.
2. Ignores order-state records for account mutation.
3. Converts trade price/size into scaled base and quote amounts.
4. Calls the account service's transactional `SettleTrade`.
5. Releases zero-remaining reservations for filled orders.
6. Advances the outbox cursor only after successful handling.

The MySQL account DAO already uses `trade_settlements.reference` as an
idempotency key. Re-delivery after a crash therefore returns success without
applying the debit/credit legs twice. Missing reservations after a prior
successful release are also treated as idempotent success.

HTTP keeps a synchronous settlement path for strong request responses. The
outbox consumer safely reprocesses the same trade because both paths use the
same settlement reference and reservation IDs.

## Orderbook Snapshots

`engine.Orderbook.Snapshot` captures asks, bids, level volumes, statuses, and
FIFO order snapshots under one read lock. `Restore` accepts only an empty book
and validates side, price, FIFO indexes, volumes, duplicate IDs, and crossed
books before replacing state.

The snapshot file contains:

- magic, format version, header size, and payload length
- command WAL index represented by the image
- capture timestamp and market
- ask and bid levels with detached order snapshots
- CRC32 over the header metadata and payload

The file is written to a temporary file, synced, atomically renamed, and the
directory is synced. `Recover` restores the snapshot first and replays command
WAL records starting at `snapshot.WALIndex + 1`.

`snapshot.Manager` can capture periodically. Its optional `Gate` must be the
same mutex used by the sequencer around command append plus orderbook apply;
this prevents a snapshot from being indexed across a partially applied
command. Snapshot serialization happens after releasing the gate.

With multiple markets, the Gateway advances WAL truncation only to:

```text
1 + min(snapshot.WALIndex for every market)
```

This prevents a fast market snapshot from deleting commands that another market
has not yet applied.

## WAL Truncation

`TruncateBefore(index)` first persists a checksum-protected logical base index,
then deletes segments that lie entirely before the segment containing `index`.
The containing segment is retained so later records remain replayable.

This ordering makes crash recovery safe:

1. Snapshot files are durable.
2. The new WAL base is durable.
3. Old segments may be deleted.

The WAL base prevents index reuse even when all earlier records are no longer
replayable. Recovery refuses to start when a market has no snapshot but the WAL
base has advanced, or when its snapshot predates the WAL base.

## Unix Domain Socket Ingest

The UDS protocol uses a 16-byte request header with magic, version, payload
length, and CRC32. A response carries status, assigned WAL index, and an error
message. Multiple client connections are accepted concurrently, but each valid
frame calls the same `GroupWriter.Append`.

This is the single-process collector for distributed clients. A future
cross-host implementation can replace the UDS transport while preserving the
same ordered collector contract.

The Gateway starts the UDS command collector automatically. Configuration:

- `EXCHANGE_DATA_DIR`: persistence root, default `data`.
- `EXCHANGE_INGEST_SOCKET`: UDS path; `off` or `disabled` turns it off.
- `EXCHANGE_SNAPSHOT_INTERVAL`: snapshot period, default `1h`.
- `EXCHANGE_WAL_SEGMENT_BYTES`: optional positive WAL segment-size override.

## Current Boundaries

- One process and one logical consumer own a WAL/outbox directory.
- Snapshot creation, prefix replay, and segment truncation are implemented.
- HTTP place/cancel and UDS ingress are wired through the command sequencer.
- Emitted matching events are drained into a durable per-market outbox.
- A durable consumer settles trade outbox records through the account service.
- File locks reject concurrent ownership of WAL/outbox/snapshot directories.
- The Gateway currently instantiates ETH and BTC with independent market
  workers and gates; additional markets can be added to the same runtime list.
- A production outbox consumer should acknowledge in small batches while
  retaining at-least-once semantics.
