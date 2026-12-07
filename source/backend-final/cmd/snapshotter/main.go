package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/command"
	snapshotstore "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/snapshot"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/wal"
)

func main() {
	var (
		walDir     = flag.String("wal-dir", "", "command WAL directory")
		bundlePath = flag.String("bundle", "", "published Bundle V2 path")
		marketsCSV = flag.String("markets", "ETH-USDT,BTC-USDT", "comma-separated markets")
		interval   = flag.Duration("interval", time.Minute, "snapshot interval")
		once       = flag.Bool("once", false, "publish one snapshot and exit")
	)
	flag.Parse()

	if *walDir == "" {
		fmt.Fprintln(os.Stderr, "snapshotter: -wal-dir is required")
		os.Exit(2)
	}
	if *bundlePath == "" {
		*bundlePath = filepath.Join(*walDir, "..", "..", "snapshots", "exchange.bundle")
	}
	markets := splitMarkets(*marketsCSV)
	if len(markets) == 0 {
		fmt.Fprintln(os.Stderr, "snapshotter: at least one market is required")
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *walDir, *bundlePath, markets, *interval, *once); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(
	ctx context.Context,
	walDir string,
	bundlePath string,
	markets []string,
	interval time.Duration,
	once bool,
) error {
	books := make(map[string]*engine.Orderbook, len(markets))
	for _, market := range markets {
		books[market] = engine.NewOrderbookWithOptions(engine.OrderbookOptions{
			KeepTrades:   false,
			SingleWriter: true,
		})
	}

	startIndex := uint64(1)
	maxOrderID := uint64(0)
	if _, err := os.Stat(bundlePath); err == nil {
		manifest, err := snapshotstore.ReadManifest(snapshotstore.ManifestPath(bundlePath))
		if err != nil {
			return fmt.Errorf("snapshotter: read manifest: %w", err)
		}
		if err := restoreBundle(ctx, bundlePath, books); err != nil {
			return err
		}
		if manifest.WALIndex == ^uint64(0) {
			return fmt.Errorf("snapshotter: snapshot WAL index exhausted")
		}
		startIndex = manifest.WALIndex + 1
		maxOrderID = manifest.MaxOrderID
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	} else {
		base, err := wal.BaseIndex(walDir)
		if err != nil {
			return err
		}
		if base > 1 {
			return fmt.Errorf(
				"snapshotter: WAL base=%d requires an existing bundle",
				base,
			)
		}
	}

	var sealedErr error
	shadow, err := snapshotstore.NewShadowSnapshotter(snapshotstore.ShadowOptions{
		WALDir:            walDir,
		Books:             books,
		StartIndex:        startIndex,
		InitialMaxOrderID: maxOrderID,
		DurableIndex: func() uint64 {
			index, err := wal.SealedDurableIndex(walDir)
			if err != nil {
				sealedErr = err
				return 0
			}
			return index
		},
		BaseIndex: func() (uint64, error) {
			return wal.BaseIndex(walDir)
		},
		StreamOptions: snapshotstore.StreamOptions{
			BufferSize: 256 << 10,
			ChunkSize:  256 << 10,
			Validated:  true,
		},
		OnApplyError: func(index uint64, cmd command.Command, applyErr error) error {
			fmt.Fprintf(
				os.Stderr,
				"snapshotter: deterministic rejection index=%d market=%s order=%d: %v\n",
				index,
				cmd.Market,
				cmd.OrderID,
				applyErr,
			)
			return nil
		},
		SnapshotPeriod: interval,
	})
	if err != nil {
		return err
	}

	publish := func() error {
		index, written, err := shadow.Publish(ctx, bundlePath)
		if err != nil {
			return err
		}
		fmt.Printf(
			"snapshotter: index=%d bytes=%d bundle=%s\n",
			index,
			written,
			bundlePath,
		)
		return nil
	}
	if once {
		return publish()
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			_, err := shadow.CatchUp(ctx)
			if err == nil {
				err = sealedErr
			}
			if err != nil {
				return err
			}
			if err := publish(); err != nil {
				return err
			}
		}
	}
}

func restoreBundle(
	ctx context.Context,
	path string,
	books map[string]*engine.Orderbook,
) error {
	seen := make(map[string]struct{}, len(books))
	_, _, err := snapshotstore.ReadBundleStream(
		ctx,
		path,
		len(books),
		func(header snapshotstore.Header) (*engine.Orderbook, error) {
			book := books[header.Market]
			if book == nil {
				return nil, fmt.Errorf("snapshotter: unexpected market %q", header.Market)
			}
			if _, exists := seen[header.Market]; exists {
				return nil, fmt.Errorf("snapshotter: duplicate market %q", header.Market)
			}
			seen[header.Market] = struct{}{}
			return book, nil
		},
		snapshotstore.StreamOptions{Validated: true},
	)
	if err != nil {
		return err
	}
	if len(seen) != len(books) {
		return fmt.Errorf("snapshotter: restored markets=%d expected=%d", len(seen), len(books))
	}
	return nil
}

func splitMarkets(value string) []string {
	parts := strings.Split(value, ",")
	seen := make(map[string]struct{}, len(parts))
	result := make([]string, 0, len(parts))
	for _, part := range parts {
		market := strings.TrimSpace(part)
		if market == "" {
			continue
		}
		if _, exists := seen[market]; exists {
			continue
		}
		seen[market] = struct{}{}
		result = append(result, market)
	}
	sort.Strings(result)
	return result
}
