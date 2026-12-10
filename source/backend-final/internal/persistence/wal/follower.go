package wal

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// Follower incrementally reads WAL records without acquiring wal.lock or
// Log.mu. In-process callers must cap maxIndex at Log.DurableIndex(). A
// cross-process caller needs an equivalent persisted durable watermark; a
// complete CRC frame alone does not prove that the primary synced it.
type Follower struct {
	dir       string
	nextIndex uint64

	currentPath string
	offset      int64
	file        *os.File
	reader      *bufio.Reader
	paths       []string
}

func NewFollower(dir string, startIndex uint64) (*Follower, error) {
	if dir == "" {
		return nil, fmt.Errorf("wal: follower directory must not be empty")
	}
	if startIndex == 0 {
		startIndex = 1
	}
	return &Follower{
		dir:       dir,
		nextIndex: startIndex,
	}, nil
}

func (f *Follower) NextIndex() uint64 {
	return f.nextIndex
}

func (f *Follower) Close() error {
	f.reader = nil
	if f.file == nil {
		return nil
	}
	err := f.file.Close()
	f.file = nil
	return err
}

// Poll reads currently available records with index <= maxIndex. A zero
// maxIndex disables the durability cap and is only safe for offline recovery.
func (f *Follower) Poll(
	ctx context.Context,
	maxIndex uint64,
	fn func(Record) error,
) (int, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if fn == nil {
		return 0, fmt.Errorf("wal: follower callback must not be nil")
	}
	baseIndex, err := readBaseIndex(f.dir)
	if err != nil {
		return 0, err
	}
	if baseIndex > f.nextIndex {
		_ = f.resetCurrent()
		f.nextIndex = baseIndex
	}

	if f.paths == nil {
		paths, err := segmentPaths(f.dir)
		if err != nil {
			return 0, err
		}
		f.paths = paths
	}
	if len(f.paths) == 0 {
		return 0, nil
	}
	if err := f.selectSegment(); err != nil {
		return 0, err
	}

	applied := 0
	for {
		if err := ctx.Err(); err != nil {
			return applied, err
		}
		selectedIndex := pathIndex(f.paths, f.currentPath)
		if selectedIndex < 0 {
			_ = f.resetCurrent()
			if err := f.reloadSegments(); err != nil {
				return applied, err
			}
			if len(f.paths) == 0 {
				return applied, nil
			}
			if err := f.selectSegment(); err != nil {
				return applied, err
			}
			selectedIndex = pathIndex(f.paths, f.currentPath)
		}
		if err := f.ensureReader(); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				_ = f.resetCurrent()
				if reloadErr := f.reloadSegments(); reloadErr != nil {
					return applied, reloadErr
				}
				continue
			}
			return applied, err
		}
		lastSegment := selectedIndex == len(f.paths)-1
		switched := false
		for {
			if err := ctx.Err(); err != nil {
				return applied, err
			}
			if maxIndex > 0 {
				nextIndex, headerReady, err := peekRecordIndex(f.reader)
				if errors.Is(err, io.EOF) {
					break
				}
				if errors.Is(err, ErrIncompleteTail) {
					if !lastSegment {
						return applied, fmt.Errorf(
							"wal: follower incomplete sealed segment %s: %w",
							filepath.Base(f.currentPath),
							err,
						)
					}
					f.resetReader()
					break
				}
				if err != nil {
					return applied, fmt.Errorf(
						"wal: follower peek %s at %d: %w",
						filepath.Base(f.currentPath),
						f.offset,
						err,
					)
				}
				if headerReady && nextIndex > maxIndex {
					return applied, nil
				}
			}
			record, size, readErr := readRecord(f.reader)
			if errors.Is(readErr, io.EOF) {
				break
			}
			if errors.Is(readErr, ErrIncompleteTail) {
				if !lastSegment {
					return applied, fmt.Errorf(
						"wal: follower incomplete sealed segment %s: %w",
						filepath.Base(f.currentPath),
						readErr,
					)
				}
				f.resetReader()
				break
			}
			if readErr != nil {
				return applied, fmt.Errorf(
					"wal: follower read %s at %d: %w",
					filepath.Base(f.currentPath),
					f.offset,
					readErr,
				)
			}
			if record.Index < f.nextIndex {
				f.offset += size
				continue
			}
			if record.Index != f.nextIndex {
				return applied, fmt.Errorf(
					"wal: follower index gap next=%d record=%d",
					f.nextIndex,
					record.Index,
				)
			}
			if maxIndex > 0 && record.Index > maxIndex {
				return applied, nil
			}
			if err := fn(record); err != nil {
				f.resetReader()
				return applied, err
			}
			f.nextIndex++
			f.offset += size
			applied++
		}

		if lastSegment {
			if err := f.reloadSegments(); err != nil {
				return applied, err
			}
			if pathIndex(f.paths, f.currentPath) == len(f.paths)-1 {
				return applied, nil
			}
			selectedIndex = pathIndex(f.paths, f.currentPath)
		}
		if !switched {
			if selectedIndex < 0 || selectedIndex+1 >= len(f.paths) {
				return applied, nil
			}
			nextPath := f.paths[selectedIndex+1]
			if nextBase, err := parseSegmentBase(nextPath); err == nil && nextBase <= f.nextIndex {
				if err := f.switchSegment(nextPath); err != nil {
					return applied, err
				}
				switched = true
			}
		}
		if !switched {
			return applied, nil
		}
	}
}

func peekRecordIndex(reader *bufio.Reader) (uint64, bool, error) {
	header, err := reader.Peek(int(recordHeaderSize))
	if errors.Is(err, io.EOF) {
		if len(header) > 0 {
			return 0, false, fmt.Errorf("%w: header: %v", ErrIncompleteTail, err)
		}
		return 0, false, io.EOF
	}
	if err != nil {
		return 0, false, fmt.Errorf("%w: header: %v", ErrIncompleteTail, err)
	}
	if binary.LittleEndian.Uint32(header[0:4]) != recordMagic ||
		binary.LittleEndian.Uint16(header[4:6]) != recordVersion ||
		binary.LittleEndian.Uint16(header[6:8]) != recordHeaderSize {
		return 0, false, nil
	}
	return binary.LittleEndian.Uint64(header[12:20]), true, nil
}

func (f *Follower) selectSegment() error {
	if f.currentPath != "" {
		return nil
	}
	selected := f.paths[0]
	for _, path := range f.paths {
		base, err := parseSegmentBase(path)
		if err != nil {
			return err
		}
		if base > f.nextIndex {
			break
		}
		selected = path
	}
	f.currentPath = selected
	f.offset = 0
	return nil
}

func (f *Follower) ensureReader() error {
	if f.file != nil && f.reader != nil {
		return nil
	}
	file, err := os.Open(f.currentPath)
	if err != nil {
		return err
	}
	if _, err := file.Seek(f.offset, io.SeekStart); err != nil {
		_ = file.Close()
		return fmt.Errorf("wal: follower seek %s: %w", filepath.Base(f.currentPath), err)
	}
	f.file = file
	f.reader = bufio.NewReaderSize(file, 64<<10)
	return nil
}

func (f *Follower) resetReader() {
	f.reader = nil
	if f.file == nil {
		return
	}
	if _, err := f.file.Seek(f.offset, io.SeekStart); err != nil {
		_ = f.file.Close()
		f.file = nil
		return
	}
	f.reader = bufio.NewReaderSize(f.file, 64<<10)
}

func (f *Follower) switchSegment(path string) error {
	if path == f.currentPath {
		return nil
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("wal: follower close %s: %w", filepath.Base(f.currentPath), err)
	}
	f.currentPath = path
	f.offset = 0
	return nil
}

func (f *Follower) resetCurrent() error {
	if err := f.Close(); err != nil {
		return err
	}
	f.currentPath = ""
	f.offset = 0
	return nil
}

func (f *Follower) reloadSegments() error {
	paths, err := segmentPaths(f.dir)
	if err != nil {
		return err
	}
	f.paths = paths
	return nil
}

func pathIndex(paths []string, target string) int {
	for i, path := range paths {
		if path == target {
			return i
		}
	}
	return -1
}

// SealedDurableIndex returns the last index in the newest sealed segment. WAL
// rotation fsyncs and closes the previous segment before creating the next one,
// so records in sealed segments are safe for an independent process to consume
// even while the active segment is being written.
func SealedDurableIndex(dir string) (uint64, error) {
	base, err := readBaseIndex(dir)
	if err != nil {
		return 0, err
	}
	paths, err := segmentPaths(dir)
	if err != nil {
		return 0, err
	}
	if len(paths) < 2 {
		if base > 0 {
			return base - 1, nil
		}
		return 0, nil
	}
	var last uint64
	for _, path := range paths[:len(paths)-1] {
		file, err := os.Open(path)
		if err != nil {
			return 0, err
		}
		iterateErr := iterateFile(file, 0, func(record Record) error {
			last = record.Index
			return nil
		})
		closeErr := file.Close()
		if iterateErr != nil {
			return 0, iterateErr
		}
		if closeErr != nil {
			return 0, closeErr
		}
	}
	if base > 0 && base-1 > last {
		return base - 1, nil
	}
	return last, nil
}

// BaseIndex reads the durable truncation watermark without acquiring wal.lock.
func BaseIndex(dir string) (uint64, error) {
	return readBaseIndex(dir)
}
