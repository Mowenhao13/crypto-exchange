package engine

import (
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestOrderIDSnowflakeLayoutAndJSON(t *testing.T) {
	const (
		nodeID    = uint16(73)
		unixMilli = OrderIDEpochMillis + 12_345
	)
	clock := time.UnixMilli(unixMilli)
	sequencer, err := NewOrderIDSequencerWithConfig(OrderIDSequencerConfig{
		NodeID: nodeID,
		Now:    func() time.Time { return clock },
	})
	if err != nil {
		t.Fatal(err)
	}

	first, err := sequencer.NextOrderID()
	if err != nil {
		t.Fatal(err)
	}
	second, err := sequencer.NextOrderID()
	if err != nil {
		t.Fatal(err)
	}

	assert(t, first.Parts(), OrderIDParts{UnixMilli: unixMilli, NodeID: nodeID, Sequence: 0})
	assert(t, second.Parts(), OrderIDParts{UnixMilli: unixMilli, NodeID: nodeID, Sequence: 1})
	if first.Uint64()>>63 != 0 || second <= first {
		t.Fatalf("order ids are not positive, monotonically increasing uint64 values")
	}

	encoded, err := json.Marshal(struct {
		OrderID OrderID
	}{OrderID: first})
	if err != nil {
		t.Fatal(err)
	}
	assert(t, string(encoded), fmt.Sprintf(`{"OrderID":"%s"}`, first))

	var decoded struct {
		OrderID OrderID
	}
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	assert(t, decoded.OrderID, first)

	parsed, err := ParseOrderID(first.String())
	if err != nil {
		t.Fatal(err)
	}
	assert(t, parsed, first)
}

func TestOrderIDReservationID(t *testing.T) {
	if got := OrderID(42).ReservationID(); got != "order:42" {
		t.Fatalf("reservation id=%q want=%q", got, "order:42")
	}
}

func TestOrderIDSequencerSequenceRolloverWaitsForNextMillisecond(t *testing.T) {
	clockMillis := OrderIDEpochMillis + 1_000
	sequencer, err := NewOrderIDSequencerWithConfig(OrderIDSequencerConfig{
		NodeID: 1,
		Now:    func() time.Time { return time.UnixMilli(clockMillis) },
		Wait: func(duration time.Duration) {
			clockMillis += duration.Milliseconds()
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	for i := 0; i <= orderIDSequenceMax; i++ {
		if _, err := sequencer.NextOrderID(); err != nil {
			t.Fatal(err)
		}
	}

	next, err := sequencer.NextOrderID()
	if err != nil {
		t.Fatal(err)
	}
	assert(t, next.Parts(), OrderIDParts{
		UnixMilli: OrderIDEpochMillis + 1_001,
		NodeID:    1,
		Sequence:  0,
	})
}

func TestOrderIDSequencerRejectsClockRollback(t *testing.T) {
	clockMillis := OrderIDEpochMillis + 10
	sequencer, err := NewOrderIDSequencerWithConfig(OrderIDSequencerConfig{
		Now: func() time.Time { return time.UnixMilli(clockMillis) },
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sequencer.NextOrderID(); err != nil {
		t.Fatal(err)
	}

	clockMillis--
	if _, err := sequencer.NextOrderID(); !errors.Is(err, ErrOrderIDClockRollback) {
		t.Fatalf("expected clock rollback error, got %v", err)
	}
}

func TestOrderIDSequencerObserveAdvancesPastRecoveredID(t *testing.T) {
	clock := time.UnixMilli(OrderIDEpochMillis + 10)
	first, err := NewOrderIDSequencerWithConfig(OrderIDSequencerConfig{
		NodeID: 7,
		Now:    func() time.Time { return clock },
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = first.NextOrderID()
	if err != nil {
		t.Fatal(err)
	}
	observed, err := first.NextOrderID()
	if err != nil {
		t.Fatal(err)
	}

	restarted, err := NewOrderIDSequencerWithConfig(OrderIDSequencerConfig{
		NodeID: 7,
		Now:    func() time.Time { return clock },
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := restarted.Observe(observed); err != nil {
		t.Fatal(err)
	}
	next, err := restarted.NextOrderID()
	if err != nil {
		t.Fatal(err)
	}
	assert(t, next.Parts().Sequence, observed.Parts().Sequence+1)
}

func TestOrderIDSequencerConcurrentUniqueness(t *testing.T) {
	const (
		workers   = 128
		perWorker = 16
	)
	clock := time.UnixMilli(OrderIDEpochMillis + 2_000)
	sequencer, err := NewOrderIDSequencerWithConfig(OrderIDSequencerConfig{
		NodeID: 9,
		Now:    func() time.Time { return clock },
	})
	if err != nil {
		t.Fatal(err)
	}

	ids := make(chan OrderID, workers*perWorker)
	errs := make(chan error, workers)
	var waitGroup sync.WaitGroup
	waitGroup.Add(workers)
	for worker := 0; worker < workers; worker++ {
		go func() {
			defer waitGroup.Done()
			for i := 0; i < perWorker; i++ {
				id, err := sequencer.NextOrderID()
				if err != nil {
					errs <- err
					return
				}
				ids <- id
			}
		}()
	}
	waitGroup.Wait()
	close(ids)
	close(errs)

	for err := range errs {
		t.Fatal(err)
	}

	seen := make(map[OrderID]struct{}, workers*perWorker)
	for id := range ids {
		if _, exists := seen[id]; exists {
			t.Fatalf("duplicate order id %s", id)
		}
		seen[id] = struct{}{}
	}
	assert(t, len(seen), workers*perWorker)
}

func TestNewOrderIDSequencerValidatesNodeID(t *testing.T) {
	if _, err := NewOrderIDSequencer(uint16(MaxOrderIDNodeID + 1)); err == nil {
		t.Fatal("expected invalid node id error")
	}
}

func TestParseOrderIDRejectsInvalidValues(t *testing.T) {
	for _, value := range []string{"0", "-1", "not-a-number", "9223372036854775808"} {
		if _, err := ParseOrderID(value); err == nil {
			t.Fatalf("expected %q to be rejected", value)
		}
	}
}

func TestOrderbookAcceptsSequencerAssignedID(t *testing.T) {
	clock := time.UnixMilli(OrderIDEpochMillis + 3_000)
	sequencer, err := NewOrderIDSequencerWithConfig(OrderIDSequencerConfig{
		NodeID: 4,
		Now:    func() time.Time { return clock },
	})
	if err != nil {
		t.Fatal(err)
	}
	id, err := sequencer.NextOrderID()
	if err != nil {
		t.Fatal(err)
	}

	ob := NewOrderbook()
	order := NewOrderWithID(id, 7, 10, true, clock.UnixNano())
	if _, err := ob.PlaceLimitOrder(10_000, order); err != nil {
		t.Fatal(err)
	}

	snapshot, ok := ob.OpenOrder(id)
	if !ok {
		t.Fatal("expected sequencer order to be indexed")
	}
	assert(t, snapshot.ID, id)
	if err := ob.CancelOrderByID(id); err != nil {
		t.Fatal(err)
	}
}
