package snapshot

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/filelock"
)

var (
	ErrNoSnapshot = errors.New("snapshot: no snapshot")
	ErrLocked     = filelock.ErrLocked
)

// Snapshot binds an orderbook image to the command WAL position represented by
// that image.
type Snapshot struct {
	Market       string
	PriceScale   uint8
	QtyScale     uint8
	QuoteScale   uint8
	ScaleVersion uint32
	WALIndex     uint64
	Timestamp    int64
	Book         engine.BookSnapshot
}

type Store struct {
	dir  string
	path string
	lock *filelock.Lock
}

func NewStore(dir string) (*Store, error) {
	if dir == "" {
		return nil, fmt.Errorf("snapshot: directory must not be empty")
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("snapshot: create directory: %w", err)
	}
	lock, err := filelock.Acquire(dir, "snapshot.lock")
	if err != nil {
		return nil, err
	}
	return &Store{
		dir:  dir,
		path: filepath.Join(dir, "snapshot.bin"),
		lock: lock,
	}, nil
}

func (s *Store) Path() string {
	return s.path
}

func (s *Store) Write(snapshot Snapshot) error {
	book := engine.NewOrderbookWithTradeHistory(false)
	if err := book.SetMarketRules(engine.MarketRules{
		PriceScale:   snapshot.PriceScale,
		QtyScale:     snapshot.QtyScale,
		QuoteScale:   snapshot.QuoteScale,
		PriceTick:    1,
		BaseLotSize:  1,
		QuoteStep:    1,
		ScaleVersion: snapshot.ScaleVersion,
	}); err != nil {
		return err
	}
	if err := book.RestoreValidated(snapshot.Book); err != nil {
		return err
	}
	_, err := s.WriteBookStream(
		context.Background(),
		BookSource{
			Market:    snapshot.Market,
			WALIndex:  snapshot.WALIndex,
			Timestamp: snapshot.Timestamp,
			Book:      book,
		},
		StreamOptions{Validated: true},
	)
	return err
}

func (s *Store) Close() error {
	if s == nil || s.lock == nil {
		return nil
	}
	err := s.lock.Close()
	s.lock = nil
	return err
}

func (s *Store) Load() (Snapshot, error) {
	book := engine.NewOrderbookWithTradeHistory(false)
	header, _, err := s.RestoreStream(
		context.Background(),
		"",
		book,
		StreamOptions{Validated: true},
	)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return Snapshot{}, ErrNoSnapshot
		}
		return Snapshot{}, err
	}
	return Snapshot{
		Market:       header.Market,
		PriceScale:   header.PriceScale,
		QtyScale:     header.QtyScale,
		QuoteScale:   header.QuoteScale,
		ScaleVersion: header.ScaleVersion,
		WALIndex:     header.WALIndex,
		Timestamp:    header.Timestamp,
		Book:         book.Snapshot(),
	}, nil
}

func writeFull(file *os.File, data []byte) error {
	for len(data) > 0 {
		n, err := file.Write(data)
		if err != nil {
			return err
		}
		if n == 0 {
			return fmt.Errorf("snapshot: short write")
		}
		data = data[n:]
	}
	return nil
}

func syncDirectory(dir string) error {
	file, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("snapshot: open directory: %w", err)
	}
	defer file.Close()
	if err := file.Sync(); err != nil {
		return fmt.Errorf("snapshot: sync directory: %w", err)
	}
	return nil
}
