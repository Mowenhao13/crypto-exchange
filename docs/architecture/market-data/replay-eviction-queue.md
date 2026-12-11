# Replay Per-Market Eviction Queue

Date: 2026-12-11

## Problem

`batchPlanner.planEviction` previously scanned the worker's global `liveRefs`
slice and filtered by market. When a hot market reached its live-order limit,
each eviction could walk unrelated references and perform two map lookups per
entry. The cost grew with the partition-wide live set and appeared in CPU
profiles as `batchPlanner.lookup`, `runtime.mapaccess2_fast64`, and
`batchPlanner.planEviction`.

## Implementation

The planner now maintains an intrusive FIFO for both:

- the global eviction order (`globalQueue`);
- one FIFO per market (`marketQueues`).

Each live order has one `evictionNode` indexed by order reference. The node has
separate global and per-market linked-list pointers, so removing or moving an
order is O(1) and does not allocate.

Planner mutation rules:

- a new/reinserted order is appended to the market FIFO and global FIFO;
- an active cancel/delete marks the order unavailable; the action result
  synchronizes the node afterward;
- a failed command is reconciled with the actual worker order map by
  `syncRef`;
- a successful eviction removes both queue links and the reference node;
- reset clears only the batch overlay and command buffers, not the live-order
  eviction FIFOs.

The queue is validated against `lookup` after each batch action, so the worker
order map remains the source of truth for order existence.

## Complexity

For a successful eviction:

```text
worker order lookup: O(1)
market FIFO removal: O(1)
global FIFO removal: O(1)
cancel command append: amortized O(1)
```

Stale nodes caused by failed commands are removed once during action
reconciliation; they do not trigger a full live-set scan.

## Tests

Run:

```bash
go test -race ./cmd/itchreplay
```

Covered cases:

- FIFO order within a market;
- per-market eviction does not inspect another market;
- reinserted reference moves to the FIFO tail;
- reset retains live FIFO state while clearing reusable batch state;
- global outstanding eviction remains bounded.

## Validation

A 150K short stage (`60s` warmup, `120s` sampling, batch `512/512`) after the
O(1) queue change produced:

| Metric | Value |
| --- | ---: |
| actual average commands/s | 134,077 |
| last 2m commands/s | 146,140 |
| total UDS p99 | 97.7 ms |
| active cancels | 9,568,207 |
| passive cancels | 4,328,054 |
| active cancel rate | 45,556/s |
| passive cancel rate | 20,606/s |
| CPU | 3.65 cores |
| Exchange RSS | 3.67 GiB |
| replay errors | 0 |

The replay CPU profile no longer has `planEviction` as a top cumulative frame.
`batchPlanner.lookup` fell from roughly 58% cumulative in the previous 150K
profile to roughly 9% here; the remaining top costs are UDS reads, action
application, and general runtime scheduling. The 150K test is a short stage, not
a long-duration soak.
