package wal

import (
	"bufio"
	"context"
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
	dir         string
	nextIndex   uint64
	currentPath string
	offset      int64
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
		f.nextIndex = baseIndex
		f.currentPath = ""
		f.offset = 0
	}

	paths, err := segmentPaths(f.dir)
	if err != nil {
		return 0, err
	}
	if len(paths) == 0 {
		return 0, nil
	}
	if err := f.selectSegment(paths); err != nil {
		return 0, err
	}

	applied := 0
	for {
		if err := ctx.Err(); err != nil {
			return applied, err
		}
		selectedIndex := pathIndex(paths, f.currentPath)
		if selectedIndex < 0 {
			paths, err = segmentPaths(f.dir)
			if err != nil {
				return applied, err
			}
			if len(paths) == 0 {
				return applied, nil
			}
			f.currentPath = ""
			f.offset = 0
			if err := f.selectSegment(paths); err != nil {
				return applied, err
			}
			selectedIndex = pathIndex(paths, f.currentPath)
		}

		file, err := os.Open(f.currentPath)
		if errors.Is(err, os.ErrNotExist) {
			f.currentPath = ""
			f.offset = 0
			continue
		}
		if err != nil {
			return applied, fmt.Errorf("wal: follower open %s: %w", filepath.Base(f.currentPath), err)
		}
		if _, err := file.Seek(f.offset, io.SeekStart); err != nil {
			_ = file.Close()
			return applied, fmt.Errorf("wal: follower seek %s: %w", filepath.Base(f.currentPath), err)
		}
		reader := bufio.NewReaderSize(file, 64<<10)
		lastSegment := selectedIndex == len(paths)-1
		switched := false
		for {
			if err := ctx.Err(); err != nil {
				_ = file.Close()
				return applied, err
			}
			record, size, readErr := readRecord(reader)
			if errors.Is(readErr, io.EOF) {
				break
			}
			if errors.Is(readErr, ErrIncompleteTail) {
				if !lastSegment {
					_ = file.Close()
					return applied, fmt.Errorf(
						"wal: follower incomplete sealed segment %s: %w",
						filepath.Base(f.currentPath),
						readErr,
					)
				}
				break
			}
			if readErr != nil {
				_ = file.Close()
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
				_ = file.Close()
				return applied, fmt.Errorf(
					"wal: follower index gap next=%d record=%d",
					f.nextIndex,
					record.Index,
				)
			}
			if maxIndex > 0 && record.Index > maxIndex {
				_ = file.Close()
				return applied, nil
			}
			if err := fn(record); err != nil {
				_ = file.Close()
				return applied, err
			}
			f.nextIndex++
			f.offset += size
			applied++
		}
		_ = file.Close()

		if lastSegment {
			return applied, nil
		}
		if !switched {
			nextPath := paths[selectedIndex+1]
			if nextBase, err := parseSegmentBase(nextPath); err == nil && nextBase <= f.nextIndex {
				f.currentPath = nextPath
				f.offset = 0
				switched = true
			}
		}
		if !switched {
			return applied, nil
		}
	}
}

func (f *Follower) selectSegment(paths []string) error {
	if f.currentPath != "" {
		return nil
	}
	selected := paths[0]
	for _, path := range paths {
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
