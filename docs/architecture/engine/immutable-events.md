# Immutable Matching Events

## Purpose

The matching core owns mutable `*Order` values inside the orderbook. Those
pointers must not cross the matching boundary because downstream persistence,
clearing, and market-data workers run asynchronously and may observe pooled
orders after they have been reset or reused.

The engine therefore emits value-only event DTOs:

- `TradeEvent`
- `OrderStateEvent`
- `Event` as the queue envelope

All event payload fields are scalar values or detached `OrderSnapshot` values.
No event contains `*Order`, a slice, a map, or another reference that can be
mutated by the orderbook after publication.

Prices, quantities, and quote amounts are integer ticks/lots. The event envelope
also carries `price_scale`, `qty_scale`, `quote_scale`, and `scale_version` so an
asynchronous consumer never needs to infer units from the market symbol.

## Lifecycle

1. A command enters the orderbook and is validated.
2. The single writer records `ACCEPTED` before matching.
3. Matching updates the in-memory book and emits one `TRADE` event per fill.
4. Each affected maker emits its resulting `PARTIALLY_FILLED` or `FILLED`
   state.
5. The incoming order emits its final `OPEN`, `PARTIALLY_FILLED`, or `FILLED`
   state.
6. Cancellation emits a final `CANCELED` state.

Events are assigned a monotonically increasing per-market sequence and sent to
`chan Event` while the orderbook lock is still held. This keeps event order
linearized with the matching state transition. A full channel applies
backpressure to the matching core rather than dropping events.

## Ownership

`EventQueue.Publish` accepts `Event` by value. Go copies the complete envelope
into the channel. `TradeEvent` and `OrderStateEvent` contain only value fields,
so no deep copy is needed and no internal order pointer escapes.

Returned `[]TradeEvent` values use the same detached representation. Mutating
them cannot mutate the core's trade history because `TradesSnapshot` also
returns value copies.

## Current Boundary

The gateway now stores only `OrderID` values in its per-user index and obtains
current state through `Orderbook.OpenOrder`, which returns `OrderSnapshot`.
This removes the previous lock-scope mismatch where the gateway could read an
engine-owned order while the matching core mutated it.

The event queue is injectable through `NewOrderbookWithEventQueue`. Persistence
and market-data workers can consume `EventQueue.Events()` without receiving
matching-core internals. A durable WAL/outbox consumer is still a separate
persistence-layer task.
