package snapshot

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"time"
)

const (
	manifestMagic      uint32 = 0x4d535843
	manifestVersion    uint16 = 1
	manifestHeaderSize uint16 = 48
)

var ErrInvalidManifest = errors.New("snapshot: invalid manifest")

type Manifest struct {
	WALIndex   uint64
	Timestamp  int64
	Entries    uint32
	Bytes      int64
	MaxOrderID uint64
}

func ManifestPath(bundlePath string) string {
	return bundlePath + ".meta"
}

func WriteManifest(path string, manifest Manifest) error {
	if path == "" {
		return fmt.Errorf("snapshot: manifest path must not be empty")
	}
	if manifest.Entries > maxBundleEntries {
		return fmt.Errorf("snapshot: too many manifest entries")
	}
	var data [manifestHeaderSize]byte
	binary.LittleEndian.PutUint32(data[0:4], manifestMagic)
	binary.LittleEndian.PutUint16(data[4:6], manifestVersion)
	binary.LittleEndian.PutUint16(data[6:8], manifestHeaderSize)
	binary.LittleEndian.PutUint64(data[8:16], manifest.WALIndex)
	binary.LittleEndian.PutUint64(data[16:24], uint64(manifest.Timestamp))
	binary.LittleEndian.PutUint32(data[24:28], manifest.Entries)
	binary.LittleEndian.PutUint64(data[28:36], uint64(manifest.Bytes))
	binary.LittleEndian.PutUint64(data[36:44], manifest.MaxOrderID)
	binary.LittleEndian.PutUint32(data[44:48], crc32.ChecksumIEEE(data[:44]))

	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return fmt.Errorf("snapshot: create manifest directory: %w", err)
	}
	tempPath := path + ".tmp"
	file, err := os.OpenFile(tempPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("snapshot: create manifest temp: %w", err)
	}
	if err := writeFull(file, data[:]); err != nil {
		_ = file.Close()
		_ = os.Remove(tempPath)
		return fmt.Errorf("snapshot: write manifest: %w", err)
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		_ = os.Remove(tempPath)
		return fmt.Errorf("snapshot: sync manifest: %w", err)
	}
	if err := file.Close(); err != nil {
		_ = os.Remove(tempPath)
		return fmt.Errorf("snapshot: close manifest: %w", err)
	}
	if err := os.Rename(tempPath, path); err != nil {
		_ = os.Remove(tempPath)
		return fmt.Errorf("snapshot: publish manifest: %w", err)
	}
	if err := syncDirectory(filepath.Dir(path)); err != nil {
		return err
	}
	return nil
}

func ReadManifest(path string) (Manifest, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Manifest{}, err
	}
	if len(data) != int(manifestHeaderSize) {
		return Manifest{}, fmt.Errorf("%w: length %d", ErrInvalidManifest, len(data))
	}
	if binary.LittleEndian.Uint32(data[0:4]) != manifestMagic ||
		binary.LittleEndian.Uint16(data[4:6]) != manifestVersion ||
		binary.LittleEndian.Uint16(data[6:8]) != manifestHeaderSize {
		return Manifest{}, fmt.Errorf("%w: header", ErrInvalidManifest)
	}
	if crc32.ChecksumIEEE(data[:44]) != binary.LittleEndian.Uint32(data[44:48]) {
		return Manifest{}, fmt.Errorf("%w: checksum", ErrInvalidManifest)
	}
	return Manifest{
		WALIndex:   binary.LittleEndian.Uint64(data[8:16]),
		Timestamp:  int64(binary.LittleEndian.Uint64(data[16:24])),
		Entries:    binary.LittleEndian.Uint32(data[24:28]),
		Bytes:      int64(binary.LittleEndian.Uint64(data[28:36])),
		MaxOrderID: binary.LittleEndian.Uint64(data[36:44]),
	}, nil
}

func NewManifest(walIndex uint64, entries int, bytes int64, maxOrderID uint64) Manifest {
	return Manifest{
		WALIndex:   walIndex,
		Timestamp:  time.Now().UnixNano(),
		Entries:    uint32(entries),
		Bytes:      bytes,
		MaxOrderID: maxOrderID,
	}
}
