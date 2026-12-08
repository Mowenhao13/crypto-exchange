package snapshot

import (
	"context"
	"fmt"
	"os"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
)

// WriteBookStream writes one V4 snapshot atomically from a live orderbook.
func (s *Store) WriteBookStream(
	ctx context.Context,
	source BookSource,
	options StreamOptions,
) (int64, error) {
	if s == nil {
		return 0, fmt.Errorf("snapshot: store must not be nil")
	}
	if err := validateBookSource(source); err != nil {
		return 0, err
	}
	tempPath := s.path + ".tmp"
	file, err := os.OpenFile(tempPath, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o600)
	if err != nil {
		return 0, fmt.Errorf("snapshot: create temp file: %w", err)
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = file.Close()
			_ = os.Remove(tempPath)
		}
	}()

	written, _, err := EncodeBookStreamV4(ctx, file, source, options)
	if err != nil {
		return 0, err
	}
	if err := file.Sync(); err != nil {
		return 0, fmt.Errorf("snapshot: sync temp file: %w", err)
	}
	if err := file.Close(); err != nil {
		return 0, fmt.Errorf("snapshot: close temp file: %w", err)
	}
	if err := os.Rename(tempPath, s.path); err != nil {
		return 0, fmt.Errorf("snapshot: publish file: %w", err)
	}
	if err := syncDirectory(s.dir); err != nil {
		return 0, err
	}
	cleanup = false
	return written, nil
}

// RestoreStream decodes the store file directly into book.
func (s *Store) RestoreStream(
	ctx context.Context,
	expectedMarket string,
	book *engine.Orderbook,
	options StreamOptions,
) (Header, int64, error) {
	if s == nil {
		return Header{}, 0, fmt.Errorf("snapshot: store must not be nil")
	}
	return RestoreFileStream(ctx, s.path, expectedMarket, book, options)
}

// LoadHeader reads and validates only the persisted V4 header.
func (s *Store) LoadHeader() (Header, error) {
	if s == nil {
		return Header{}, fmt.Errorf("snapshot: store must not be nil")
	}
	header, err := LoadSnapshotHeader(s.path)
	if os.IsNotExist(err) {
		return Header{}, ErrNoSnapshot
	}
	return header, err
}
