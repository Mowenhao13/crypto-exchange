package replication

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/command"
)

func TestEpochApplierFencingAndReplicationStream(t *testing.T) {
	var appliedCount atomic.Int32
	applier := NewEpochApplier(func(rec Record) error {
		appliedCount.Add(1)
		return nil
	})

	// Epoch 2 record accepted
	if err := applier.Apply(Record{Epoch: 2, SeqIndex: 1, Symbol: "BTC-USDT", Kind: command.KindPlaceLimit}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// Stale Epoch 1 must be fenced
	if err := applier.Apply(Record{Epoch: 1, SeqIndex: 2, Symbol: "BTC-USDT", Kind: command.KindPlaceLimit}); !errors.Is(err, ErrStaleEpoch) {
		t.Fatalf("expected ErrStaleEpoch, got %v", err)
	}
	// Duplicate SeqIndex 1 in Epoch 2 is idempotent
	if err := applier.Apply(Record{Epoch: 2, SeqIndex: 1, Symbol: "BTC-USDT", Kind: command.KindPlaceLimit}); err != nil {
		t.Fatalf("expected idempotent ignore, got %v", err)
	}
	if appliedCount.Load() != 1 {
		t.Fatalf("expected 1 applied record, got %d", appliedCount.Load())
	}

	// Test live TCP Broadcaster -> Follow stream
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	b := NewBroadcaster()
	go func() { _ = b.Serve(ln) }()
	defer b.Close()

	b.Publish(Record{Epoch: 2, SeqIndex: 2, Symbol: "BTC-USDT", Kind: command.KindPlaceLimit, OrderID: 10})
	b.Publish(Record{Epoch: 2, SeqIndex: 3, Symbol: "BTC-USDT", Kind: command.KindPlaceMarket, OrderID: 11})

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	go func() { _ = Follow(ctx, ln.Addr().String(), applier) }()

	deadline := time.Now().Add(1500 * time.Millisecond)
	for time.Now().Before(deadline) {
		_, seq := applier.State()
		if seq == 3 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	_, seq := applier.State()
	t.Fatalf("expected standby to catch up to seq 3, got %d", seq)
}
