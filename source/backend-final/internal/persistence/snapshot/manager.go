package snapshot

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/command"
)

type SequenceSource interface {
	LastIndex() (uint64, error)
}

// Manager captures one market's orderbook and persists it atomically.
// Gate must be the shared sequencer mutex used around command append + apply;
// when supplied, snapshot capture cannot interleave with a command transition.
type Manager struct {
	Market       string
	Book         *engine.Orderbook
	Sequence     SequenceSource
	Store        *Store
	Interval     time.Duration
	Now          func() time.Time
	Gate         *sync.Mutex
	AfterCapture func(Snapshot) error
}

func (m *Manager) Capture() (Snapshot, error) {
	if err := m.validate(); err != nil {
		return Snapshot{}, err
	}
	snapshot, err := m.captureConsistent()
	if err != nil {
		return Snapshot{}, err
	}
	if err := m.Store.Write(snapshot); err != nil {
		return Snapshot{}, err
	}
	if m.AfterCapture != nil {
		if err := m.AfterCapture(snapshot); err != nil {
			return Snapshot{}, err
		}
	}
	return snapshot, nil
}

func (m *Manager) captureConsistent() (Snapshot, error) {
	if m.Gate != nil {
		m.Gate.Lock()
		defer m.Gate.Unlock()
	}

	walIndex, err := m.Sequence.LastIndex()
	if err != nil {
		return Snapshot{}, fmt.Errorf("snapshot: read WAL index: %w", err)
	}
	now := time.Now
	if m.Now != nil {
		now = m.Now
	}
	rules := m.Book.MarketRules()
	return Snapshot{
		Market:       m.Market,
		PriceScale:   rules.PriceScale,
		QtyScale:     rules.QtyScale,
		QuoteScale:   rules.QuoteScale,
		ScaleVersion: rules.ScaleVersion,
		WALIndex:     walIndex,
		Timestamp:    now().UnixNano(),
		Book:         m.Book.Snapshot(),
	}, nil
}

// Run captures snapshots periodically until the context is canceled. The
// caller must arrange the sequencer gate described by Manager.Gate.
func (m *Manager) Run(ctx context.Context) error {
	if err := m.validate(); err != nil {
		return err
	}
	if m.Interval <= 0 {
		return fmt.Errorf("snapshot: interval must be positive")
	}

	ticker := time.NewTicker(m.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if _, err := m.Capture(); err != nil {
				return err
			}
		}
	}
}

func (m *Manager) validate() error {
	if m.Market == "" {
		return fmt.Errorf("snapshot: market must not be empty")
	}
	if m.Book == nil {
		return fmt.Errorf("snapshot: orderbook must not be nil")
	}
	if m.Sequence == nil {
		return fmt.Errorf("snapshot: sequence source must not be nil")
	}
	if m.Store == nil {
		return fmt.Errorf("snapshot: store must not be nil")
	}
	return nil
}

// Recover restores a snapshot and replays only commands after its WAL index.
func Recover(
	store *Store,
	journal *command.Journal,
	market string,
	book *engine.Orderbook,
) (Snapshot, bool, error) {
	if store == nil || journal == nil || book == nil {
		return Snapshot{}, false, fmt.Errorf("snapshot: recovery dependencies must not be nil")
	}
	snapshot, err := store.Load()
	if errors.Is(err, ErrNoSnapshot) {
		return Snapshot{}, false, nil
	}
	if err != nil {
		return Snapshot{}, false, err
	}
	if snapshot.Market != market {
		return Snapshot{}, false, fmt.Errorf(
			"snapshot: market mismatch file=%q requested=%q",
			snapshot.Market,
			market,
		)
	}
	if snapshot.WALIndex == math.MaxUint64 {
		return Snapshot{}, false, fmt.Errorf("snapshot: WAL index exhausted")
	}
	if err := book.SetMarketRules(engine.MarketRules{
		PriceScale:   snapshot.PriceScale,
		QtyScale:     snapshot.QtyScale,
		QuoteScale:   snapshot.QuoteScale,
		PriceTick:    1,
		BaseLotSize:  1,
		QuoteStep:    1,
		ScaleVersion: snapshot.ScaleVersion,
	}); err != nil {
		return Snapshot{}, false, fmt.Errorf("snapshot: set market rules: %w", err)
	}
	if err := book.Restore(snapshot.Book); err != nil {
		return Snapshot{}, false, fmt.Errorf("snapshot: restore orderbook: %w", err)
	}
	if err := journal.ReplayOrderbooksFrom(
		snapshot.WALIndex+1,
		map[string]*engine.Orderbook{market: book},
	); err != nil {
		return Snapshot{}, false, fmt.Errorf("snapshot: replay after WAL index %d: %w", snapshot.WALIndex, err)
	}
	return snapshot, true, nil
}
