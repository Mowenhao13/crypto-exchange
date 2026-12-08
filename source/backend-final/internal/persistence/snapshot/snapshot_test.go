package snapshot

import (
	"context"
	"errors"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/command"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/wal"
)

func TestStoreV4RoundTrip(t *testing.T) {
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	book := newSnapshotTestBook(t)
	snapshot := Snapshot{
		Market:       "ETH-USDT",
		PriceScale:   8,
		QtyScale:     8,
		QuoteScale:   6,
		ScaleVersion: 1,
		WALIndex:     42,
		Timestamp:    123,
		Book:         book.Snapshot(),
	}
	if err := store.Write(snapshot); err != nil {
		t.Fatal(err)
	}
	loaded, err := store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(loaded, snapshot) {
		t.Fatalf("loaded %+v, want %+v", loaded, snapshot)
	}
	header, err := store.LoadHeader()
	if err != nil {
		t.Fatal(err)
	}
	if header.Version != snapshotVersionV4 || header.WALIndex != snapshot.WALIndex {
		t.Fatalf("unexpected header: %+v", header)
	}
}

func TestStoreMissingAndExclusive(t *testing.T) {
	dir := t.TempDir()
	first, err := NewStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := first.Load(); !errors.Is(err, ErrNoSnapshot) {
		t.Fatalf("expected no snapshot, got %v", err)
	}
	if _, err := NewStore(dir); !errors.Is(err, ErrLocked) {
		t.Fatalf("expected lock error, got %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := NewStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
}

func TestStoreCorruptV4LeavesNoLoadableSnapshot(t *testing.T) {
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := store.Write(Snapshot{
		Market:       "ETH-USDT",
		PriceScale:   8,
		QtyScale:     8,
		QuoteScale:   6,
		ScaleVersion: 1,
		WALIndex:     1,
		Timestamp:    2,
		Book:         newSnapshotTestBook(t).Snapshot(),
	}); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(store.Path())
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] ^= 0xff
	if err := os.WriteFile(store.Path(), data, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Load(); err == nil {
		t.Fatal("expected corrupt V4 snapshot")
	}
}

func TestManagerPeriodicCaptureWritesV4(t *testing.T) {
	journal, err := command.Open(t.TempDir(), wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	book := newSnapshotTestBook(t)
	manager := Manager{
		Market:   "ETH-USDT",
		Book:     book,
		Sequence: journal,
		Store:    store,
		Interval: 5 * time.Millisecond,
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- manager.Run(ctx) }()
	deadline := time.Now().Add(2 * time.Second)
	for {
		header, err := store.LoadHeader()
		if err == nil {
			if header.Version != snapshotVersionV4 {
				t.Fatalf("version=%d", header.Version)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("snapshot was not written")
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("manager error=%v", err)
	}
}

func TestRecoverSnapshotThenReplayRemainder(t *testing.T) {
	journal, err := command.Open(t.TempDir(), wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	book := engine.NewOrderbook()
	appendSnapshotCommand(t, journal, book, 1, 9_999, true)
	if err := store.Write(Snapshot{
		Market:       "ETH-USDT",
		PriceScale:   8,
		QtyScale:     8,
		QuoteScale:   6,
		ScaleVersion: 1,
		WALIndex:     1,
		Timestamp:    1,
		Book:         book.Snapshot(),
	}); err != nil {
		t.Fatal(err)
	}
	appendSnapshotCommand(t, journal, book, 2, 10_001, false)

	recovered := engine.NewOrderbook()
	recoveredSnapshot, used, err := Recover(store, journal, "ETH-USDT", recovered)
	if err != nil {
		t.Fatal(err)
	}
	if !used || recoveredSnapshot.WALIndex != 1 {
		t.Fatalf("unexpected recovery snapshot: used=%v snapshot=%+v", used, recoveredSnapshot)
	}
	if !reflect.DeepEqual(recovered.Snapshot(), book.Snapshot()) {
		t.Fatal("snapshot plus WAL replay mismatch")
	}
}

func newSnapshotTestBook(t *testing.T) *engine.Orderbook {
	t.Helper()
	book := engine.NewOrderbook()
	for _, item := range []struct {
		id    engine.OrderID
		size  engine.QtyLots
		price engine.PriceTicks
		bid   bool
	}{
		{id: 1, size: 2, price: 10_000, bid: false},
		{id: 2, size: 3, price: 10_000, bid: false},
		{id: 3, size: 1, price: 10_001, bid: false},
		{id: 4, size: 4, price: 9_999, bid: true},
	} {
		order := engine.NewOrderWithID(item.id, int64(item.id), item.size, item.bid, int64(item.id))
		if _, err := book.PlaceLimitOrder(item.price, order); err != nil {
			t.Fatal(err)
		}
	}
	return book
}

func appendSnapshotCommand(
	t *testing.T,
	journal *command.Journal,
	book *engine.Orderbook,
	id engine.OrderID,
	price engine.PriceTicks,
	bid bool,
) {
	t.Helper()
	cmd := command.Command{
		Kind:         command.KindPlaceLimit,
		Market:       "ETH-USDT",
		OrderID:      id,
		UserID:       int64(id),
		Size:         1,
		Price:        price,
		Bid:          bid,
		Timestamp:    int64(id),
		QuantityUnit: engine.QuantityUnitBase,
		TimeInForce:  engine.TimeInForceGTC,
	}
	future, err := journal.Append(context.Background(), cmd)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := future.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	order := engine.NewOrderWithID(id, int64(id), 1, bid, int64(id))
	if _, err := book.PlaceLimitOrder(price, order); err != nil {
		t.Fatal(err)
	}
}
