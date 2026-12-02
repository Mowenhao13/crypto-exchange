# Strongly Typed SPSC Event Ring

## Scope

The matching core emits immutable `engine.Event` values to persistence and
broadcast consumers. This branch moves the event handoff from a channel-backed
queue to a strongly typed SPSC ring buffer:

```text
matching core -> EventQueue -> pumpEvents -> outbox -> clearing / Kafka
```

The event payload never passes through a channel. Channels are used only as
coalesced wake-up signals for blocking and context cancellation.

## Topology

- One matching-core goroutine publishes events.
- One persistence pump goroutine consumes events.
- Each market owns an independent `EventQueue`.
- Multiple markets run in parallel, but each queue remains SPSC.

`EventQueue.Publish` keeps the existing backpressure behavior: publishing blocks
when the ring is full and resumes after the consumer frees a slot.

## Mutations

- The ring stores `Event` values directly; there is no `interface{}` adaptation.
- Capacity is rounded up to a power of two, with a minimum usable capacity of
  one slot.
- `TryPush` and `TryPop` use per-slot sequence numbers for publication and
  release ordering.
- The producer reads the consumer cursor to distinguish full from empty at the
  sequence-number wrap boundary.
- Popped values are cleared from their slots so strings and future pointer
  fields do not remain live in the ring.
- `Next(ctx)` waits on a coalesced notification channel and observes context
  cancellation when the ring is empty.

## Conformance

The implementation is covered by:

- FIFO tests across capacity wrap.
- Capacity one and full-queue boundary tests.
- Concurrent producer/consumer integrity tests.
- Porcupine linearizability history checks.
- Race Detector stress runs.
- Allocation tests and direct ring benchmarks.

This branch does not introduce an MPSC implementation. Sequencer ingress uses a
different topology and should be migrated separately after its own conformance
and load tests.
