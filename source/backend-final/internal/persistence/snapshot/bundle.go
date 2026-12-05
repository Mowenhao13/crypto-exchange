package snapshot

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

const (
	bundleMagic      uint32 = 0x4c425358
	bundleVersion    uint16 = 1
	bundleHeaderSize uint16 = 16
	entryHeaderSize         = 4
	maxBundleEntries        = 1_000_000
)

var ErrInvalidBundle = errors.New("snapshot: invalid bundle")

// WriteBundle writes all snapshots to one append-only container and performs
// one file sync followed by one parent-directory sync.
func WriteBundle(path string, snapshots []Snapshot) (int64, error) {
	return writeBundle(path, snapshots, false)
}

// WriteBundleValidated is WriteBundle for snapshots already validated by the
// producer. It still validates the container structure.
func WriteBundleValidated(path string, snapshots []Snapshot) (int64, error) {
	return writeBundle(path, snapshots, true)
}

func writeBundle(path string, snapshots []Snapshot, validated bool) (int64, error) {
	if path == "" {
		return 0, fmt.Errorf("snapshot: bundle path must not be empty")
	}
	if len(snapshots) > maxBundleEntries {
		return 0, fmt.Errorf("snapshot: too many bundle entries: %d", len(snapshots))
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return 0, fmt.Errorf("snapshot: create bundle directory: %w", err)
	}

	tempPath := path + ".tmp"
	file, err := os.OpenFile(tempPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return 0, fmt.Errorf("snapshot: create bundle temp file: %w", err)
	}

	var header [bundleHeaderSize]byte
	binary.LittleEndian.PutUint32(header[0:4], bundleMagic)
	binary.LittleEndian.PutUint16(header[4:6], bundleVersion)
	binary.LittleEndian.PutUint16(header[6:8], bundleHeaderSize)
	binary.LittleEndian.PutUint32(header[8:12], uint32(len(snapshots)))
	if err := writeFull(file, header[:]); err != nil {
		_ = file.Close()
		return 0, fmt.Errorf("snapshot: write bundle header: %w", err)
	}

	var total int64 = int64(bundleHeaderSize)
	for _, snapshot := range snapshots {
		var frame []byte
		var err error
		if validated {
			frame, err = encodeSnapshotValidated(snapshot)
		} else {
			frame, err = encodeSnapshot(snapshot)
		}
		if err != nil {
			_ = file.Close()
			return 0, err
		}
		var length [entryHeaderSize]byte
		binary.LittleEndian.PutUint32(length[:], uint32(len(frame)))
		if err := writeFull(file, length[:]); err != nil {
			_ = file.Close()
			return 0, fmt.Errorf("snapshot: write bundle entry header: %w", err)
		}
		if err := writeFull(file, frame); err != nil {
			_ = file.Close()
			return 0, fmt.Errorf("snapshot: write bundle entry: %w", err)
		}
		total += int64(entryHeaderSize + len(frame))
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return 0, fmt.Errorf("snapshot: sync bundle: %w", err)
	}
	if err := file.Close(); err != nil {
		return 0, fmt.Errorf("snapshot: close bundle: %w", err)
	}
	if err := os.Rename(tempPath, path); err != nil {
		return 0, fmt.Errorf("snapshot: publish bundle: %w", err)
	}
	if err := syncDirectory(filepath.Dir(path)); err != nil {
		return 0, err
	}
	return total, nil
}

// ReadBundle streams bundle entries and decodes each snapshot exactly once.
// expectedEntries <= 0 disables the count check.
func ReadBundle(path string, expectedEntries int) ([]Snapshot, int64, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, 0, fmt.Errorf("snapshot: open bundle: %w", err)
	}
	defer file.Close()

	var header [bundleHeaderSize]byte
	if _, err := io.ReadFull(file, header[:]); err != nil {
		return nil, 0, fmt.Errorf("%w: header: %v", ErrInvalidBundle, err)
	}
	if binary.LittleEndian.Uint32(header[0:4]) != bundleMagic {
		return nil, 0, fmt.Errorf("%w: magic mismatch", ErrInvalidBundle)
	}
	if binary.LittleEndian.Uint16(header[4:6]) != bundleVersion {
		return nil, 0, fmt.Errorf("%w: unsupported version", ErrInvalidBundle)
	}
	if binary.LittleEndian.Uint16(header[6:8]) != bundleHeaderSize {
		return nil, 0, fmt.Errorf("%w: header size mismatch", ErrInvalidBundle)
	}
	count := int(binary.LittleEndian.Uint32(header[8:12]))
	if count > maxBundleEntries {
		return nil, 0, fmt.Errorf("%w: too many entries %d", ErrInvalidBundle, count)
	}
	if expectedEntries > 0 && count != expectedEntries {
		return nil, 0, fmt.Errorf(
			"%w: entries=%d expected=%d",
			ErrInvalidBundle,
			count,
			expectedEntries,
		)
	}

	snapshots := make([]Snapshot, count)
	var total int64 = int64(bundleHeaderSize)
	maxFrameSize := int(snapshotHeaderSize) + maxSnapshotPayload
	for i := 0; i < count; i++ {
		var length [entryHeaderSize]byte
		if _, err := io.ReadFull(file, length[:]); err != nil {
			return nil, total, fmt.Errorf("%w: entry %d header: %v", ErrInvalidBundle, i, err)
		}
		frameSize := int(binary.LittleEndian.Uint32(length[:]))
		if frameSize < int(snapshotHeaderSize) || frameSize > maxFrameSize {
			return nil, total, fmt.Errorf("%w: entry %d size %d", ErrInvalidBundle, i, frameSize)
		}
		frame := make([]byte, frameSize)
		if _, err := io.ReadFull(file, frame); err != nil {
			return nil, total, fmt.Errorf("%w: entry %d payload: %v", ErrInvalidBundle, i, err)
		}
		snapshot, err := decodeSnapshot(frame)
		if err != nil {
			return nil, total, fmt.Errorf("snapshot: decode bundle entry %d: %w", i, err)
		}
		snapshots[i] = snapshot
		total += int64(entryHeaderSize + frameSize)
	}
	var trailing [1]byte
	if n, err := file.Read(trailing[:]); n != 0 || (err != nil && !errors.Is(err, io.EOF)) {
		if err == nil {
			err = fmt.Errorf("unexpected trailing data")
		}
		return nil, total, fmt.Errorf("%w: trailing data: %v", ErrInvalidBundle, err)
	}
	return snapshots, total, nil
}
