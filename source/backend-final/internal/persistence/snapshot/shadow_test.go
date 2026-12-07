package snapshot

import (
	"context"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/command"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/wal"
)

func TestShadowSnapshotterPublishesCaughtUpBundle(t *testing.T) {
	walDir := t.TempDir()
	journal, err := command.Open(walDir, wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()

	commands := []command.Command{
		{
			Kind:         command.KindPlaceLimit,
			Market:       "ETH-USDT",
			OrderID:      1,
			UserID:       10,
			Size:         2,
			Price:        100,
			Bid:          true,
			Timestamp:    1,
			QuantityUnit: engine.QuantityUnitBase,
			TimeInForce:  engine.TimeInForceGTC,
		},
		{
			Kind:         command.KindPlaceLimit,
			Market:       "BTC-USDT",
			OrderID:      2,
			UserID:       20,
			Size:         3,
			Price:        200,
			Bid:          false,
			Timestamp:    2,
			QuantityUnit: engine.QuantityUnitBase,
			TimeInForce:  engine.TimeInForceGTC,
		},
	}
	future, err := journal.AppendBatch(context.Background(), commands, command.BatchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := future.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}

	shadowBooks := map[string]*engine.Orderbook{
		"ETH-USDT": engine.NewOrderbookWithOptions(engine.OrderbookOptions{
			SingleWriter: true,
		}),
		"BTC-USDT": engine.NewOrderbookWithOptions(engine.OrderbookOptions{
			SingleWriter: true,
		}),
	}
	published := uint64(0)
	shadow, err := NewShadowSnapshotter(ShadowOptions{
		WALDir:       walDir,
		Books:        shadowBooks,
		StartIndex:   1,
		DurableIndex: journal.DurableIndex,
		BaseIndex:    journal.BaseIndex,
		StreamOptions: StreamOptions{
			ChunkSize: 4 << 10,
			Validated: true,
		},
		OnPublished: func(index uint64, _ string) error {
			published = index
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "shadow.bundle")
	index, _, err := shadow.Publish(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	if index != 2 || published != 2 {
		t.Fatalf("index=%d published=%d", index, published)
	}

	restored := map[string]*engine.Orderbook{
		"ETH-USDT": engine.NewOrderbookWithTradeHistory(false),
		"BTC-USDT": engine.NewOrderbookWithTradeHistory(false),
	}
	if _, _, err := ReadBundleStream(
		context.Background(),
		path,
		2,
		func(header Header) (*engine.Orderbook, error) {
			return restored[header.Market], nil
		},
		StreamOptions{Validated: true},
	); err != nil {
		t.Fatal(err)
	}
	for market, book := range shadowBooks {
		if !reflect.DeepEqual(restored[market].Snapshot(), book.Snapshot()) {
			t.Fatalf("%s shadow snapshot mismatch", market)
		}
	}
}
