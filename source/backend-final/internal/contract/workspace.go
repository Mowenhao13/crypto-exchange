package contract

// DefaultMaxRetainedEvents caps the event buffer capacity retained in a pooled
// BatchWorkspace so an occasional sweep spike does not pin memory forever.
const DefaultMaxRetainedEvents = 65_536

// EventBuffer is an architecture-owned contiguous buffer borrowed by a pure
// core during a single batch call. In steady state Emit appends with zero heap
// allocations and no interface dispatch.
type EventBuffer struct {
	Items []Event
}

// NewEventBuffer allocates an EventBuffer with the given initial capacity.
func NewEventBuffer(capacity int) EventBuffer {
	if capacity < 0 {
		capacity = 0
	}
	return EventBuffer{
		Items: make([]Event, 0, capacity),
	}
}

// Emit appends one pointer-free Event value in-place.
func (b *EventBuffer) Emit(ev Event) {
	b.Items = append(b.Items, ev)
}

// Reset discards contents in O(1) without clearing elements because Event is
// guaranteed to be pointer-free (GC noscan).
func (b *EventBuffer) Reset() {
	b.Items = b.Items[:0]
}

// ResetCapped resets the buffer and replaces the backing array if it grew
// beyond maxRetained capacity.
func (b *EventBuffer) ResetCapped(maxRetained int) {
	if maxRetained > 0 && cap(b.Items) > maxRetained {
		b.Items = make([]Event, 0, maxRetained)
		return
	}
	b.Items = b.Items[:0]
}

// BatchWorkspace owns all transient slices required for one deterministic
// PrepareBatch -> ApplyBatch -> FinalizeBatch execution cycle.
type BatchWorkspace struct {
	Commands          []Command
	PreRejects        []RejectCode
	Outcomes          []CommandOutcome
	MatchEvents       EventBuffer
	AccountEvents     EventBuffer
	MaxRetainedEvents int
}

// NewBatchWorkspace preallocates a reusable workspace for up to maxBatch
// commands per cycle.
func NewBatchWorkspace(maxBatch int, eventCap int) *BatchWorkspace {
	if maxBatch < 0 {
		maxBatch = 0
	}
	if eventCap < 0 {
		eventCap = 0
	}
	return &BatchWorkspace{
		Commands:          make([]Command, 0, maxBatch),
		PreRejects:        make([]RejectCode, 0, maxBatch),
		Outcomes:          make([]CommandOutcome, 0, maxBatch),
		MatchEvents:       NewEventBuffer(eventCap),
		AccountEvents:     NewEventBuffer(eventCap),
		MaxRetainedEvents: DefaultMaxRetainedEvents,
	}
}

// Prepare sizes PreRejects and Outcomes to match batchLen and clears them so
// stale flags from the previous batch cannot leak across cycles.
func (w *BatchWorkspace) Prepare(batchLen int) {
	if cap(w.PreRejects) < batchLen {
		w.PreRejects = make([]RejectCode, batchLen)
	} else {
		w.PreRejects = w.PreRejects[:batchLen]
		clear(w.PreRejects)
	}
	if cap(w.Outcomes) < batchLen {
		w.Outcomes = make([]CommandOutcome, batchLen)
	} else {
		w.Outcomes = w.Outcomes[:batchLen]
		clear(w.Outcomes)
	}
	w.MatchEvents.Reset()
	w.AccountEvents.Reset()
}

// Reset returns all transient buffers to empty state for the next cycle.
func (w *BatchWorkspace) Reset() {
	w.Commands = w.Commands[:0]
	w.PreRejects = w.PreRejects[:0]
	w.Outcomes = w.Outcomes[:0]
	w.MatchEvents.ResetCapped(w.MaxRetainedEvents)
	w.AccountEvents.ResetCapped(w.MaxRetainedEvents)
}
