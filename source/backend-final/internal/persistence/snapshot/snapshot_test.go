package snapshot

import (
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/command"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/wal"
)

func TestStoreRoundTrip(t *testing.T) {
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	book := newSnapshotTestBook(t)
	snapshot := Snapshot{
		Market:    "ETH-USDT",
		WALIndex:  42,
		Timestamp: 123,
		Book:      book.Snapshot(),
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
}

func TestBundleRoundTripAndValidation(t *testing.T) {
	book := newSnapshotTestBook(t)
	input := []Snapshot{
		{
			Market:    "ETH-USDT",
			WALIndex:  42,
			Timestamp: 123,
			Book:      book.Snapshot(),
		},
		{
			Market:    "BTC-USDT",
			WALIndex:  43,
			Timestamp: 124,
			Book:      book.Snapshot(),
		},
	}
	path := filepath.Join(t.TempDir(), "snapshot.bundle")
	written, err := WriteBundle(path, input)
	if err != nil {
		t.Fatal(err)
	}
	loaded, read, err := ReadBundle(path, len(input))
	if err != nil {
		t.Fatal(err)
	}
	if written != read {
		t.Fatalf("bundle bytes written=%d read=%d", written, read)
	}
	if !reflect.DeepEqual(loaded, input) {
		t.Fatal("bundle round trip changed snapshots")
	}
	if _, _, err := ReadBundle(path, len(input)+1); !errors.Is(err, ErrInvalidBundle) {
		t.Fatalf("expected count error, got %v", err)
	}

	file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.Write([]byte{0xff}); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := ReadBundle(path, len(input)); !errors.Is(err, ErrInvalidBundle) {
		t.Fatalf("expected trailing data error, got %v", err)
	}
}

func TestSnapshotDecodeV1AppliesDefaultOrderTerms(t *testing.T) {
	market := "ETH-USDT"
	payloadSize := 6 + len(market) + levelHeaderSize + orderSnapshotSizeV1
	frame := make([]byte, int(snapshotHeaderSize)+payloadSize)
	binary.LittleEndian.PutUint32(frame[0:4], snapshotMagic)
	binary.LittleEndian.PutUint16(frame[4:6], snapshotVersionV1)
	binary.LittleEndian.PutUint16(frame[6:8], snapshotHeaderSize)
	binary.LittleEndian.PutUint32(frame[8:12], uint32(payloadSize))
	binary.LittleEndian.PutUint64(frame[12:20], 1)
	binary.LittleEndian.PutUint64(frame[20:28], 2)

	payload := frame[snapshotHeaderSize:]
	binary.LittleEndian.PutUint16(payload[0:2], uint16(len(market)))
	binary.LittleEndian.PutUint32(payload[2:6], 1)
	offset := 6
	copy(payload[offset:offset+len(market)], market)
	offset += len(market)

	binary.LittleEndian.PutUint64(payload[offset+1:offset+9], math.Float64bits(9_000))
	binary.LittleEndian.PutUint64(payload[offset+9:offset+17], math.Float64bits(2))
	binary.LittleEndian.PutUint32(payload[offset+17:offset+21], 1)
	offset += levelHeaderSize
	binary.LittleEndian.PutUint64(payload[offset:offset+8], 10)
	binary.LittleEndian.PutUint64(payload[offset+8:offset+16], 20)
	binary.LittleEndian.PutUint64(payload[offset+16:offset+24], math.Float64bits(9_000))
	binary.LittleEndian.PutUint64(payload[offset+24:offset+32], math.Float64bits(2))
	payload[offset+33] = byte(engine.OrderStatusOpen)
	binary.LittleEndian.PutUint64(payload[offset+34:offset+42], 100)

	checksum := crc32.Update(0, crc32.IEEETable, frame[:28])
	checksum = crc32.Update(checksum, crc32.IEEETable, payload)
	binary.LittleEndian.PutUint32(frame[28:32], checksum)

	decoded, err := decodeSnapshot(frame)
	if err != nil {
		t.Fatal(err)
	}
	order := decoded.Book.Asks[0].Orders[0]
	if order.OriginalSize != 2 || order.FilledSize != 0 || order.Size != 2 {
		t.Fatalf("unexpected quantities: %+v", order)
	}
	if order.Type != engine.OrderTypeLimit ||
		order.QuantityUnit != engine.QuantityUnitBase ||
		order.TimeInForce != engine.TimeInForceGTC {
		t.Fatalf("unexpected default terms: %+v", order)
	}
}

func TestStoreMissingAndCorruptSnapshot(t *testing.T) {
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Load(); !errors.Is(err, ErrNoSnapshot) {
		t.Fatalf("expected no snapshot, got %v", err)
	}

	book := newSnapshotTestBook(t)
	if err := store.Write(Snapshot{
		Market:    "ETH-USDT",
		WALIndex:  1,
		Timestamp: 2,
		Book:      book.Snapshot(),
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
	if _, err := store.Load(); !errors.Is(err, ErrCorruptSnapshot) {
		t.Fatalf("expected corrupt snapshot, got %v", err)
	}
}

func TestSnapshotStoreDirectoryIsExclusive(t *testing.T) {
	dir := t.TempDir()
	first, err := NewStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewStore(dir); !errors.Is(err, ErrLocked) {
		t.Fatalf("expected locked snapshot store, got %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := NewStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestManagerPeriodicCapture(t *testing.T) {
	journal, err := command.Open(t.TempDir(), wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	book := newSnapshotTestBook(t)
	manager := Manager{
		Market:   "ETH-USDT",
		Book:     book,
		Sequence: journal,
		Store:    store,
		Interval: 5 * time.Millisecond,
		Now:      func() time.Time { return time.Unix(100, 200) },
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- manager.Run(ctx)
	}()

	var loaded Snapshot
	deadline := time.Now().Add(2 * time.Second)
	for {
		loaded, err = store.Load()
		if err == nil {
			break
		}
		if !errors.Is(err, ErrNoSnapshot) {
			t.Fatal(err)
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for periodic snapshot")
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("manager returned %v", err)
	}
	if loaded.Market != "ETH-USDT" || loaded.Timestamp != time.Unix(100, 200).UnixNano() {
		t.Fatalf("unexpected snapshot metadata: %+v", loaded)
	}
	if !reflect.DeepEqual(loaded.Book, book.Snapshot()) {
		t.Fatalf("snapshot book mismatch")
	}
}

func TestRecoverSnapshotThenReplayRemainder(t *testing.T) {
	journalDir := t.TempDir()
	journal, err := command.Open(journalDir, wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	book := engine.NewOrderbook()
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	firstCommands := []command.Command{
		limitCommand(1, 10, 10, 10_000, false, 100),
		limitCommand(2, 20, 4, 10_000, true, 101),
		limitCommand(3, 30, 5, 9_900, true, 102),
	}
	for _, cmd := range firstCommands {
		applyJournaledCommand(t, journal, book, cmd)
	}

	manager := Manager{
		Market:   "ETH-USDT",
		Book:     book,
		Sequence: journal,
		Store:    store,
	}
	snapshot, err := manager.Capture()
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.WALIndex != 3 {
		t.Fatalf("snapshot WAL index = %d", snapshot.WALIndex)
	}

	secondCommands := []command.Command{
		{
			Kind:      command.KindPlaceMarket,
			Market:    "ETH-USDT",
			OrderID:   engine.OrderID(4),
			UserID:    10,
			Size:      2,
			Bid:       false,
			Timestamp: 103,
		},
		{
			Kind:         command.KindMove,
			Market:       "ETH-USDT",
			OrderID:      engine.OrderID(3),
			UserID:       30,
			Size:         5,
			Price:        9_800,
			Bid:          true,
			Timestamp:    104,
			QuantityUnit: engine.QuantityUnitBase,
			TimeInForce:  engine.TimeInForceGTC,
		},
		{
			Kind:      command.KindCancel,
			Market:    "ETH-USDT",
			OrderID:   engine.OrderID(1),
			UserID:    10,
			Timestamp: 105,
		},
	}
	for _, cmd := range secondCommands {
		applyJournaledCommand(t, journal, book, cmd)
	}
	if err := journal.Close(); err != nil {
		t.Fatal(err)
	}

	reopenedJournal, err := command.Open(journalDir, wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopenedJournal.Close()
	recovered := engine.NewOrderbook()
	usedSnapshot, ok, err := Recover(store, reopenedJournal, "ETH-USDT", recovered)
	if err != nil {
		t.Fatal(err)
	}
	if !ok || usedSnapshot.WALIndex != 3 {
		t.Fatalf("unexpected recovery snapshot: ok=%v snapshot=%+v", ok, usedSnapshot)
	}
	if !reflect.DeepEqual(recovered.Snapshot(), book.Snapshot()) {
		t.Fatalf("recovered book %+v, want %+v", recovered.Snapshot(), book.Snapshot())
	}
}

func newSnapshotTestBook(t *testing.T) *engine.Orderbook {
	t.Helper()
	book := engine.NewOrderbook()
	for _, command := range []struct {
		id    engine.OrderID
		size  float64
		price float64
		bid   bool
	}{
		{id: 1, size: 2, price: 10_000, bid: false},
		{id: 2, size: 3, price: 10_000, bid: false},
		{id: 3, size: 1, price: 10_001, bid: false},
		{id: 4, size: 4, price: 9_999, bid: true},
	} {
		order := engine.NewOrderWithID(command.id, int64(command.id), command.size, command.bid, int64(command.id))
		if _, err := book.PlaceLimitOrder(command.price, order); err != nil {
			t.Fatal(err)
		}
	}
	return book
}

func limitCommand(id engine.OrderID, userID int64, size, price float64, bid bool, timestamp int64) command.Command {
	return command.Command{
		Kind:      command.KindPlaceLimit,
		Market:    "ETH-USDT",
		OrderID:   id,
		UserID:    userID,
		Size:      size,
		Price:     price,
		Bid:       bid,
		Timestamp: timestamp,
	}
}

func applyJournaledCommand(t *testing.T, journal *command.Journal, book *engine.Orderbook, cmd command.Command) {
	t.Helper()
	future, err := journal.Append(context.Background(), cmd)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := future.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	order := engine.NewOrderWithID(cmd.OrderID, cmd.UserID, cmd.Size, cmd.Bid, cmd.Timestamp)
	var applyErr error
	switch cmd.Kind {
	case command.KindPlaceLimit:
		_, applyErr = book.PlaceLimitOrder(cmd.Price, order)
	case command.KindPlaceMarket:
		_, applyErr = book.PlaceMarketOrder(order)
	case command.KindCancel:
		applyErr = book.CancelOrderByID(cmd.OrderID)
	case command.KindMove:
		_, applyErr = book.MoveOrderByIDAt(
			cmd.OrderID,
			cmd.Price,
			cmd.Size,
			cmd.Timestamp,
		)
	default:
		t.Fatalf("unknown command kind %d", cmd.Kind)
	}
	if applyErr != nil {
		t.Fatal(applyErr)
	}
}

func BenchmarkSnapshotStoreWrite(b *testing.B) {
	store, err := NewStore(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	book := engine.NewOrderbook()
	var id engine.OrderID
	for level := 0; level < 100; level++ {
		for order := 0; order < 10; order++ {
			id++
			bid := level%2 == 0
			price := float64(20_000 + level*10)
			if bid {
				price = float64(10_000 - level*10)
			}
			placed := engine.NewOrderWithID(id, int64(order), 1, bid, int64(id))
			if _, err := book.PlaceLimitOrder(price, placed); err != nil {
				b.Fatal(err)
			}
		}
	}
	snapshot := Snapshot{
		Market:    "ETH-USDT",
		WALIndex:  10_000,
		Timestamp: 20_000,
		Book:      book.Snapshot(),
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := store.Write(snapshot); err != nil {
			b.Fatal(err)
		}
	}
}
