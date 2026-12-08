package snapshot

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/command"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/wal"
)

// ShadowOptions configures a read-only WAL follower that owns a separate set of
// orderbooks and publishes snapshots without touching the primary matching
// books.
type ShadowOptions struct {
	WALDir            string
	Books             map[string]*engine.Orderbook
	StartIndex        uint64
	InitialMaxOrderID uint64
	DurableIndex      func() uint64
	BaseIndex         func() (uint64, error)
	StreamOptions     StreamOptions
	OnApplyError      func(index uint64, cmd command.Command, err error) error
	OnPublished       func(index uint64, path string) error
	SnapshotPeriod    time.Duration
}

// ShadowSnapshotter is a single-writer WAL consumer. CatchUp and snapshot
// publication are serialized on its owner goroutine.
type ShadowSnapshotter struct {
	mu sync.Mutex

	books         map[string]*engine.Orderbook
	markets       []string
	follower      *wal.Follower
	durableIndex  func() uint64
	baseIndex     func() (uint64, error)
	streamOptions StreamOptions
	onApplyError  func(index uint64, cmd command.Command, err error) error
	onPublished   func(index uint64, path string) error
	period        time.Duration
	applied       uint64
	maxOrderID    uint64
}

func NewShadowSnapshotter(options ShadowOptions) (*ShadowSnapshotter, error) {
	if options.WALDir == "" {
		return nil, fmt.Errorf("snapshot: shadow WAL directory must not be empty")
	}
	if options.DurableIndex == nil {
		return nil, fmt.Errorf("snapshot: shadow durable index source must not be nil")
	}
	if len(options.Books) == 0 {
		return nil, fmt.Errorf("snapshot: shadow requires at least one orderbook")
	}
	books := make(map[string]*engine.Orderbook, len(options.Books))
	markets := make([]string, 0, len(options.Books))
	for market, book := range options.Books {
		if market == "" || book == nil {
			return nil, fmt.Errorf("snapshot: invalid shadow market %q", market)
		}
		books[market] = book
		markets = append(markets, market)
	}
	sort.Strings(markets)

	start := options.StartIndex
	if start == 0 {
		start = 1
	}
	if options.BaseIndex != nil {
		base, err := options.BaseIndex()
		if err != nil {
			return nil, err
		}
		if base > start {
			return nil, fmt.Errorf(
				"snapshot: shadow start index %d predates WAL base %d",
				start,
				base,
			)
		}
	}
	follower, err := wal.NewFollower(options.WALDir, start)
	if err != nil {
		return nil, err
	}
	streamOptions, err := options.StreamOptions.normalized()
	if err != nil {
		return nil, err
	}
	period := options.SnapshotPeriod
	if period <= 0 {
		period = time.Second
	}
	return &ShadowSnapshotter{
		books:         books,
		markets:       markets,
		follower:      follower,
		durableIndex:  options.DurableIndex,
		baseIndex:     options.BaseIndex,
		streamOptions: streamOptions,
		onApplyError:  options.OnApplyError,
		onPublished:   options.OnPublished,
		period:        period,
		applied:       start - 1,
		maxOrderID:    options.InitialMaxOrderID,
	}, nil
}

func (s *ShadowSnapshotter) AppliedIndex() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.applied
}

// CatchUp applies all currently durable WAL records to the shadow orderbooks.
func (s *ShadowSnapshotter) CatchUp(ctx context.Context) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	_, err := s.follower.Poll(ctx, s.durableIndex(), func(record wal.Record) error {
		cmd, err := command.DecodeTrusted(record.Data)
		if err != nil {
			return fmt.Errorf("snapshot: decode WAL index %d: %w", record.Index, err)
		}
		book := s.books[cmd.Market]
		if book == nil {
			return fmt.Errorf("snapshot: WAL index %d references unknown market %q", record.Index, cmd.Market)
		}
		if err := applyShadowCommand(book, cmd); err != nil {
			if s.onApplyError == nil {
				return fmt.Errorf("snapshot: apply WAL index %d: %w", record.Index, err)
			}
			if err := s.onApplyError(record.Index, cmd, err); err != nil {
				return err
			}
		}
		if uint64(cmd.OrderID) > s.maxOrderID {
			s.maxOrderID = uint64(cmd.OrderID)
		}
		s.applied = record.Index
		return nil
	})
	return s.applied, err
}

// Publish waits until the shadow is caught up, then streams one Bundle V2 and
// invokes OnPublished only after the file and parent directory are durable.
func (s *ShadowSnapshotter) Publish(ctx context.Context, path string) (uint64, int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, err := s.follower.Poll(ctx, s.durableIndex(), func(record wal.Record) error {
		cmd, err := command.DecodeTrusted(record.Data)
		if err != nil {
			return fmt.Errorf("snapshot: decode WAL index %d: %w", record.Index, err)
		}
		book := s.books[cmd.Market]
		if book == nil {
			return fmt.Errorf("snapshot: WAL index %d references unknown market %q", record.Index, cmd.Market)
		}
		if err := applyShadowCommand(book, cmd); err != nil {
			if s.onApplyError == nil {
				return fmt.Errorf("snapshot: apply WAL index %d: %w", record.Index, err)
			}
			if err := s.onApplyError(record.Index, cmd, err); err != nil {
				return err
			}
		}
		if uint64(cmd.OrderID) > s.maxOrderID {
			s.maxOrderID = uint64(cmd.OrderID)
		}
		s.applied = record.Index
		return nil
	}); err != nil {
		return 0, 0, err
	}

	now := time.Now().UnixNano()
	sources := make([]BookSource, 0, len(s.markets))
	for _, market := range s.markets {
		sources = append(sources, BookSource{
			Market:    market,
			WALIndex:  s.applied,
			Timestamp: now,
			Book:      s.books[market],
		})
	}
	written, err := WriteBundleStream(ctx, path, sources, s.streamOptions)
	if err != nil {
		return 0, 0, err
	}
	if err := WriteManifest(
		ManifestPath(path),
		NewManifest(s.applied, len(sources), written, s.maxOrderID),
	); err != nil {
		return 0, 0, err
	}
	if s.onPublished != nil {
		if err := s.onPublished(s.applied, path); err != nil {
			return 0, 0, err
		}
	}
	return s.applied, written, nil
}

// Run catches up periodically and publishes on each trigger.
func (s *ShadowSnapshotter) Run(
	ctx context.Context,
	path string,
	trigger <-chan struct{},
) error {
	ticker := time.NewTicker(s.period)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if _, err := s.CatchUp(ctx); err != nil {
				return err
			}
		case _, ok := <-trigger:
			if !ok {
				return nil
			}
			if _, _, err := s.Publish(ctx, path); err != nil {
				return err
			}
		}
	}
}

func applyShadowCommand(book *engine.Orderbook, cmd command.Command) error {
	if err := cmd.ValidateMarketRules(book.MarketRules()); err != nil {
		return err
	}
	switch cmd.Kind {
	case command.KindPlaceLimit:
		_, err := book.PlaceLimitOrderSpec(cmd.Price, cmd.OrderSpec())
		return err
	case command.KindPlaceMarket:
		_, err := book.PlaceMarketOrderSpec(cmd.OrderSpec())
		return err
	case command.KindCancel:
		return book.CancelOrderByIDAt(cmd.OrderID, cmd.Timestamp)
	case command.KindMove:
		_, err := book.MoveOrderByIDAt(cmd.OrderID, cmd.Price, cmd.Size, cmd.Timestamp)
		return err
	default:
		return fmt.Errorf("snapshot: unsupported shadow command kind %d", cmd.Kind)
	}
}
