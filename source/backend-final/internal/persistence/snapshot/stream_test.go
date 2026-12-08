package snapshot

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
)

func TestStreamV4StoreRoundTripAndHeader(t *testing.T) {
	sourceBook := newSnapshotTestBook(t)
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	source := BookSource{
		Market:    "ETH-USDT",
		WALIndex:  99,
		Timestamp: 1234,
		Book:      sourceBook,
	}
	written, err := store.WriteBookStream(context.Background(), source, StreamOptions{ChunkSize: 4 << 10})
	if err != nil {
		t.Fatal(err)
	}
	if written <= int64(snapshotHeaderSizeV4)+streamTrailerSize {
		t.Fatalf("unexpected V4 size %d", written)
	}
	header, err := store.LoadHeader()
	if err != nil {
		t.Fatal(err)
	}
	if header.Version != snapshotVersionV4 ||
		header.Market != source.Market ||
		header.PriceScale != 8 ||
		header.QtyScale != 8 ||
		header.QuoteScale != 6 ||
		header.ScaleVersion != 1 ||
		header.WALIndex != source.WALIndex ||
		header.Timestamp != source.Timestamp {
		t.Fatalf("unexpected header: %+v", header)
	}

	restored := engine.NewOrderbookWithTradeHistory(false)
	restoredHeader, read, err := store.RestoreStream(
		context.Background(),
		source.Market,
		restored,
		StreamOptions{Validated: true},
	)
	if err != nil {
		t.Fatal(err)
	}
	if read != written {
		t.Fatalf("read=%d written=%d", read, written)
	}
	if restoredHeader.WALIndex != source.WALIndex {
		t.Fatalf("restored WAL index=%d", restoredHeader.WALIndex)
	}
	if !reflect.DeepEqual(restored.Snapshot(), sourceBook.Snapshot()) {
		t.Fatal("V4 stream round trip changed the orderbook")
	}
}

func TestBundleV2StreamRestoresWithoutSnapshotMaterialization(t *testing.T) {
	eth := newSnapshotTestBook(t)
	btc := newSnapshotTestBook(t)
	root := t.TempDir()
	path := filepath.Join(root, "snapshots.bundle")
	sources := []BookSource{
		{Market: "ETH-USDT", WALIndex: 10, Timestamp: 100, Book: eth},
		{Market: "BTC-USDT", WALIndex: 11, Timestamp: 101, Book: btc},
	}
	if _, err := WriteBundleStream(
		context.Background(),
		path,
		sources,
		StreamOptions{ChunkSize: 4 << 10, Validated: true},
	); err != nil {
		t.Fatal(err)
	}

	targets := map[string]*engine.Orderbook{}
	headers, _, err := ReadBundleStream(
		context.Background(),
		path,
		len(sources),
		func(header Header) (*engine.Orderbook, error) {
			book := engine.NewOrderbookWithTradeHistory(false)
			targets[header.Market] = book
			return book, nil
		},
		StreamOptions{Validated: true},
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(headers) != 2 || len(targets) != 2 {
		t.Fatalf("headers=%d targets=%d", len(headers), len(targets))
	}
	if !reflect.DeepEqual(targets["ETH-USDT"].Snapshot(), eth.Snapshot()) {
		t.Fatal("ETH snapshot mismatch")
	}
	if !reflect.DeepEqual(targets["BTC-USDT"].Snapshot(), btc.Snapshot()) {
		t.Fatal("BTC snapshot mismatch")
	}
}

func TestV4RestoreChecksumFailureLeavesTargetEmpty(t *testing.T) {
	book := newSnapshotTestBook(t)
	path := filepath.Join(t.TempDir(), "corrupt-v3.bin")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := EncodeBookStreamV4(
		context.Background(),
		file,
		BookSource{Market: "ETH-USDT", WALIndex: 1, Timestamp: 2, Book: book},
		StreamOptions{ChunkSize: 4 << 10},
	); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	payloadOffset := int(snapshotHeaderSizeV4) + len("ETH-USDT") + 4
	data[payloadOffset] ^= 0xff
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}

	target := engine.NewOrderbookWithTradeHistory(false)
	if _, _, err := RestoreFileStream(
		context.Background(),
		path,
		"ETH-USDT",
		target,
		StreamOptions{Validated: true},
	); err == nil {
		t.Fatal("expected checksum failure")
	}
	if target.ActiveOrderCount() != 0 || target.AskLevelCount() != 0 || target.BidLevelCount() != 0 {
		t.Fatal("failed restore polluted target orderbook")
	}
}
