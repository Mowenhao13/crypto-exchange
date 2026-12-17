package trade

import (
	"errors"
	"fmt"
	"sync"
)

// ErrStaleEpoch is returned when an async persistence stream observes an event
// from an epoch older than one already committed for the same shard.
var ErrStaleEpoch = errors.New("trade: stale control-plane epoch")

// EpochGate tracks the highest committed Epoch per shard in a consumer process.
// Zero-epoch events are allowed for legacy single-node/replay paths; distributed
// matching-core events always set a non-zero fencing Epoch.
type EpochGate struct {
	mu     sync.Mutex
	shards map[string]uint64
}

// NewEpochGate creates an empty per-shard epoch watermark.
func NewEpochGate() *EpochGate {
	return &EpochGate{shards: make(map[string]uint64)}
}

// Check validates all events in a batch before the handler writes anything.
// A batch spanning multiple shards is allowed and checked independently.
// Validation is side-effect free; Commit advances the watermark only after the
// underlying write succeeds, so a transient database error can be retried.
func (g *EpochGate) Check(events []Event) error {
	if g == nil {
		return nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, event := range events {
		if event.Epoch == 0 {
			continue
		}
		shard := eventShard(event)
		if shard == "" {
			// No authoritative shard scope is available on this event. Reject
			// instead of allowing a non-zero epoch to bypass fencing silently.
			return fmt.Errorf("%w: empty shard for epoch %d", ErrStaleEpoch, event.Epoch)
		}
		if highest := g.shards[shard]; event.Epoch < highest {
			return fmt.Errorf("%w: shard %s got epoch %d < committed %d", ErrStaleEpoch, shard, event.Epoch, highest)
		}
	}
	return nil
}

// Commit advances per-shard watermarks after the durable write has succeeded.
func (g *EpochGate) Commit(events []Event) {
	if g == nil {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, event := range events {
		if event.Epoch == 0 {
			continue
		}
		shard := eventShard(event)
		if shard == "" {
			continue
		}
		if event.Epoch > g.shards[shard] {
			g.shards[shard] = event.Epoch
		}
	}
}

// eventShard derives the stable shard scope. Trade events currently carry the
// canonical symbol; callers can set ShardID explicitly when available.
func eventShard(event Event) string {
	if event.ShardID != "" {
		return event.ShardID
	}
	return event.Symbol
}
