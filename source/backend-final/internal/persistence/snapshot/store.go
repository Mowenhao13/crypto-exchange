package snapshot

import (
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
	Market    string
	WALIndex  uint64
	Timestamp int64
	Book      engine.BookSnapshot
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
	frame, err := encodeSnapshot(snapshot)
	if err != nil {
		return err
	}

	tempPath := s.path + ".tmp"
	file, err := os.OpenFile(tempPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("snapshot: create temp file: %w", err)
	}
	if err := writeFull(file, frame); err != nil {
		_ = file.Close()
		return fmt.Errorf("snapshot: write temp file: %w", err)
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return fmt.Errorf("snapshot: sync temp file: %w", err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("snapshot: close temp file: %w", err)
	}
	if err := os.Rename(tempPath, s.path); err != nil {
		return fmt.Errorf("snapshot: publish file: %w", err)
	}
	if err := syncDirectory(s.dir); err != nil {
		return err
	}
	return nil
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
	frame, err := os.ReadFile(s.path)
	if errors.Is(err, os.ErrNotExist) {
		return Snapshot{}, ErrNoSnapshot
	}
	if err != nil {
		return Snapshot{}, fmt.Errorf("snapshot: read file: %w", err)
	}
	snapshot, err := decodeSnapshot(frame)
	if err != nil {
		return Snapshot{}, err
	}
	return snapshot, nil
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
