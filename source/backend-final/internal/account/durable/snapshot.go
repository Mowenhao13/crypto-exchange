package durable

import (
	"encoding/gob"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
)

const snapshotVersion = 1

type snapshotEnvelope struct {
	Version      int
	WALIndex     uint64
	CommandIndex uint64
	State        account.MemoryState
}

func loadSnapshot(path string) (snapshotEnvelope, error) {
	snapshot, err := readSnapshot(path)
	if err == nil {
		return snapshot, nil
	}
	previous := path + ".prev"
	snapshot, previousErr := readSnapshot(previous)
	if previousErr == nil {
		return snapshot, nil
	}
	if errors.Is(previousErr, os.ErrNotExist) {
		return snapshotEnvelope{}, os.ErrNotExist
	}
	return snapshotEnvelope{}, fmt.Errorf(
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
	if snapshot.Version != snapshotVersion {
		return snapshotEnvelope{}, fmt.Errorf(
			"account durable: unsupported snapshot version %d",
			snapshot.Version,
		)
	}
	return snapshot, nil
}

func writeSnapshot(path string, snapshot snapshotEnvelope) error {
	snapshot.Version = snapshotVersion
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return fmt.Errorf("account durable: create snapshot directory: %w", err)
	}
	tempPath := path + ".tmp"
	file, err := os.OpenFile(tempPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("account durable: create snapshot: %w", err)
	}
	encodeErr := gob.NewEncoder(file).Encode(snapshot)
	if encodeErr == nil {
		encodeErr = file.Sync()
	}
	closeErr := file.Close()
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
	return syncDirectory(filepath.Dir(path))
}

func loadProjectionCursor(path string) (uint64, error) {
	contents, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("account durable: read projection cursor: %w", err)
	}
	value := strings.TrimSpace(string(contents))
	if value == "" {
		return 0, nil
	}
	index, err := strconv.ParseUint(value, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("account durable: parse projection cursor: %w", err)
	}
	return index, nil
}

func writeProjectionCursor(path string, index uint64) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return fmt.Errorf("account durable: create cursor directory: %w", err)
	}
	tempPath := path + ".tmp"
	contents := []byte(strconv.FormatUint(index, 10) + "\n")
	file, err := os.OpenFile(tempPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("account durable: create projection cursor: %w", err)
	}
	writeErr := error(nil)
	if _, err := file.Write(contents); err != nil {
		writeErr = err
	} else if err := file.Sync(); err != nil {
		writeErr = err
	}
	closeErr := file.Close()
	if writeErr != nil {
		return fmt.Errorf("account durable: write projection cursor: %w", writeErr)
	}
	if closeErr != nil {
		return fmt.Errorf("account durable: close projection cursor: %w", closeErr)
	}
	if err := os.Rename(tempPath, path); err != nil {
		return fmt.Errorf("account durable: publish projection cursor: %w", err)
	}
	return syncDirectory(filepath.Dir(path))
}

func syncDirectory(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
