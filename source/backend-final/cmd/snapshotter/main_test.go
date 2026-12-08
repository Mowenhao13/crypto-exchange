package main

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/command"
	snapshotstore "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/snapshot"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/wal"
)

func TestRunPublishesFromSealedWALWithoutWriterLock(t *testing.T) {
	walDir := t.TempDir()
	log, err := wal.Open(walDir, wal.Options{MaxSegmentBytes: 100})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 6; i++ {
		payload, err := command.Encode(command.Command{
			Kind:         command.KindPlaceLimit,
			Market:       "ETH-USDT",
			OrderID:      engine.OrderID(i + 1),
			UserID:       1,
			Size:         1,
			Price:        engine.PriceTicks(100 + i),
			Bid:          true,
			Timestamp:    int64(i + 1),
			QuantityUnit: engine.QuantityUnitBase,
			TimeInForce:  engine.TimeInForceGTC,
		})
		if err != nil {
			_ = log.Close()
			t.Fatal(err)
		}
		future, err := log.Append(context.Background(), payload)
		if err != nil {
			_ = log.Close()
			t.Fatal(err)
		}
		if _, err := future.Wait(context.Background()); err != nil {
			_ = log.Close()
			t.Fatal(err)
		}
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}

	bundlePath := filepath.Join(t.TempDir(), "exchange.bundle")
	if err := run(
		context.Background(),
		walDir,
		bundlePath,
		[]string{"ETH-USDT"},
		time.Second,
		true,
	); err != nil {
		t.Fatal(err)
	}
	manifest, err := snapshotstore.ReadManifest(snapshotstore.ManifestPath(bundlePath))
	if err != nil {
		t.Fatal(err)
	}
	if manifest.WALIndex == 0 {
		t.Fatal("expected a sealed WAL snapshot index")
	}
}
