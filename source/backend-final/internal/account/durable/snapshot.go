package durable

import (
	"encoding/gob"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
)

const (
	snapshotVersion              = 2
	legacyAccountSnapshotVersion = 1
)

type snapshotEnvelope struct {
	Version       int
	WALIndex      uint64 // legacy migration watermark; not a runtime WAL
	CommandIndex  uint64
	ChangeVersion uint64
	State         account.MemoryState
}

func loadSnapshot(path string) (snapshotEnvelope, bool, error) {
	snapshot, err := readSnapshot(path)
	if err == nil {
		return snapshot, true, nil
	}
	previous := path + ".prev"
	snapshot, previousErr := readSnapshot(previous)
	if previousErr == nil {
		return snapshot, true, nil
	}
	if errors.Is(err, os.ErrNotExist) && errors.Is(previousErr, os.ErrNotExist) {
		return snapshotEnvelope{}, false, nil
	}
	return snapshotEnvelope{}, false, fmt.Errorf(
		"account durable: read snapshot %s: %w (previous: %v)",
		path,
		err,
		previousErr,
	)
}

func readSnapshot(path string) (snapshotEnvelope, error) {
	file, err := os.Open(path)
	if err != nil {
		return snapshotEnvelope{}, err
	}
	defer file.Close()

	var snapshot snapshotEnvelope
	if err := gob.NewDecoder(file).Decode(&snapshot); err != nil {
		return snapshotEnvelope{}, fmt.Errorf("account durable: decode snapshot: %w", err)
	}
	if snapshot.Version != snapshotVersion &&
		snapshot.Version != legacyAccountSnapshotVersion {
		return snapshotEnvelope{}, fmt.Errorf(
			"account durable: unsupported snapshot version %d",
			snapshot.Version,
		)
	}
	return snapshot, nil
}

func writeSnapshot(path string, snapshot snapshotEnvelope) error {
	snapshot.Version = snapshotVersion
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return fmt.Errorf("account durable: create snapshot directory: %w", err)
	}

	tempFile, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp-")
	if err != nil {
		return fmt.Errorf("account durable: create snapshot: %w", err)
	}
	tempPath := tempFile.Name()
	cleanupTemp := true
	defer func() {
		if cleanupTemp {
			_ = os.Remove(tempPath)
		}
	}()

	encodeErr := gob.NewEncoder(tempFile).Encode(snapshot)
	if encodeErr == nil {
		encodeErr = tempFile.Sync()
	}
	closeErr := tempFile.Close()
	if encodeErr != nil {
		return fmt.Errorf("account durable: write snapshot: %w", encodeErr)
	}
	if closeErr != nil {
		return fmt.Errorf("account durable: close snapshot: %w", closeErr)
	}
	if _, err := os.Stat(path); err == nil {
		if err := os.Rename(path, path+".prev"); err != nil {
			return fmt.Errorf("account durable: preserve previous snapshot: %w", err)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("account durable: inspect snapshot: %w", err)
	}
	if err := os.Rename(tempPath, path); err != nil {
		return fmt.Errorf("account durable: publish snapshot: %w", err)
	}
	cleanupTemp = false
	return syncDirectory(dir)
}

func syncDirectory(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
