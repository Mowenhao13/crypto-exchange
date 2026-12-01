package wal

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/filelock"
)

const (
	DefaultMaxSegmentBytes int64 = 64 << 20
	segmentSuffix                = ".wal"
	checkpointInterval           = 256
	baseIndexFile                = "wal.base"
)

var (
	ErrClosed         = errors.New("wal: closed")
	ErrIndexExhausted = errors.New("wal: index exhausted")
	ErrStopIteration  = errors.New("wal: stop iteration")
	ErrInvalidBase    = errors.New("wal: invalid base index")
	ErrLocked         = filelock.ErrLocked
	readerPool        = sync.Pool{
		New: func() any {
			return bufio.NewReaderSize(nil, 64<<10)
		},
	}
)

// Options controls WAL persistence. A zero MaxSegmentBytes uses the default.
type Options struct {
	MaxSegmentBytes int64
	Now             func() time.Time
}

func (o Options) normalized() Options {
	if o.MaxSegmentBytes <= 0 {
		o.MaxSegmentBytes = DefaultMaxSegmentBytes
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	return o
}

// Log is a segmented binary write-ahead log. AppendBatch writes all frames in a
// batch before performing one sync per touched segment.
type Log struct {
	mu sync.Mutex

	dir string
	opt Options

	current        *os.File
	currentPath    string
	currentBase    uint64
	currentSize    int64
	currentRecords int
	writeBuf       []byte

	checkpoints []checkpoint

	nextIndex uint64
	baseIndex uint64
	writeErr  error
	closed    bool
	lock      *filelock.Lock
}

type checkpoint struct {
	index  uint64
	path   string
	offset int64
}

type segmentScan struct {
	lastIndex   uint64
	size        int64
	records     int
	checkpoints []checkpoint
}

// Open opens or creates a WAL directory and repairs only an incomplete final
// record. Checksum or structural corruption in committed records is reported.
func Open(dir string, options Options) (*Log, error) {
	if dir == "" {
		return nil, fmt.Errorf("wal: directory must not be empty")
	}
	options = options.normalized()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("wal: create directory: %w", err)
	}
	lock, err := filelock.Acquire(dir, "wal.lock")
	if err != nil {
		return nil, err
	}
	lockOwned := true
	defer func() {
		if lockOwned {
			_ = lock.Close()
		}
	}()

	paths, err := segmentPaths(dir)
	if err != nil {
		return nil, err
	}

	var (
		lastIndex      uint64
		checkpoints    []checkpoint
		currentRecords int
	)
	for i, path := range paths {
		lastInRun := i == len(paths)-1
		scan, err := scanSegment(path, lastInRun)
		if err != nil {
			return nil, err
		}
		if scan.lastIndex < lastIndex {
			return nil, fmt.Errorf("%w: non-monotonic index %d after %d", ErrCorrupt, scan.lastIndex, lastIndex)
		}
		lastIndex = scan.lastIndex
		checkpoints = append(checkpoints, scan.checkpoints...)
		currentRecords = scan.records
	}

	baseIndex, err := readBaseIndex(dir)
	if err != nil {
		return nil, err
	}
	nextIndex := lastIndex + 1
	if baseIndex > nextIndex {
		nextIndex = baseIndex
	}

	log := &Log{
		dir:         dir,
		opt:         options,
		nextIndex:   nextIndex,
		baseIndex:   baseIndex,
		checkpoints: checkpoints,
		lock:        lock,
	}

	if len(paths) > 0 {
		path := paths[len(paths)-1]
		file, err := os.OpenFile(path, os.O_RDWR|os.O_APPEND, 0o600)
		if err != nil {
			return nil, fmt.Errorf("wal: open active segment: %w", err)
		}
		info, err := file.Stat()
		if err != nil {
			_ = file.Close()
			return nil, fmt.Errorf("wal: stat active segment: %w", err)
		}
		base, err := parseSegmentBase(path)
		if err != nil {
			_ = file.Close()
			return nil, err
		}
		log.current = file
		log.currentPath = path
		log.currentBase = base
		log.currentSize = info.Size()
		log.currentRecords = currentRecords
	}
	lockOwned = false
	return log, nil
}

// Append durably appends one payload and returns its monotonic index.
func (l *Log) Append(payload []byte) (uint64, error) {
	indexes, err := l.AppendBatch([][]byte{payload})
	if err != nil {
		return 0, err
	}
	return indexes[0], nil
}

// AppendBatch durably appends payloads in order. All records in the batch are
// visible only after their segment sync completes.
func (l *Log) AppendBatch(payloads [][]byte) ([]uint64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.closed {
		return nil, ErrClosed
	}
	if l.writeErr != nil {
		return nil, l.writeErr
	}
	if len(payloads) == 0 {
		return []uint64{}, nil
	}
	if uint64(len(payloads)) > ^uint64(0)-l.nextIndex {
		return nil, ErrIndexExhausted
	}
	for _, payload := range payloads {
		if len(payload) > maxPayloadSize {
			return nil, ErrPayloadTooLarge
		}
	}

	indexes := make([]uint64, len(payloads))
	newCheckpoints := make([]checkpoint, 0, len(payloads)/checkpointInterval+1)

	l.writeBuf = l.writeBuf[:0]
	for i, payload := range payloads {
		index := l.nextIndex + uint64(i)
		indexes[i] = index
		frameSize := int64(recordHeaderSize) + int64(len(payload))
		bufferedSize := l.currentSize + int64(len(l.writeBuf))
		if l.current == nil || (bufferedSize > 0 && bufferedSize+frameSize > l.opt.MaxSegmentBytes) {
			if err := l.flushWriteBuffer(); err != nil {
				l.writeErr = err
				return nil, err
			}
			if err := l.rotate(indexes[i]); err != nil {
				l.writeErr = err
				return nil, err
			}
		}
		if l.currentRecords%checkpointInterval == 0 {
			newCheckpoints = append(newCheckpoints, checkpoint{
				index:  indexes[i],
				path:   l.currentPath,
				offset: l.currentSize + int64(len(l.writeBuf)),
			})
		}
		var err error
		l.writeBuf, err = appendRecord(l.writeBuf, index, l.opt.Now().UnixNano(), payload)
		if err != nil {
			l.writeErr = err
			return nil, err
		}
		l.currentRecords++
	}
	if err := l.flushWriteBuffer(); err != nil {
		l.writeErr = err
		return nil, err
	}
	if err := syncData(l.current); err != nil {
		l.writeErr = fmt.Errorf("wal: sync: %w", err)
		return nil, l.writeErr
	}

	l.checkpoints = append(l.checkpoints, newCheckpoints...)
	l.nextIndex += uint64(len(payloads))
	return indexes, nil
}

func (l *Log) flushWriteBuffer() error {
	if len(l.writeBuf) == 0 {
		return nil
	}
	if err := writeFull(l.current, l.writeBuf); err != nil {
		return fmt.Errorf("wal: append: %w", err)
	}
	l.currentSize += int64(len(l.writeBuf))
	l.writeBuf = l.writeBuf[:0]
	return nil
}

func (l *Log) rotate(firstIndex uint64) error {
	if l.current != nil {
		if err := syncData(l.current); err != nil {
			return fmt.Errorf("wal: sync previous segment: %w", err)
		}
		if err := l.current.Close(); err != nil {
			return fmt.Errorf("wal: close previous segment: %w", err)
		}
		l.current = nil
	}

	path := filepath.Join(l.dir, segmentName(firstIndex))
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		return fmt.Errorf("wal: create segment: %w", err)
	}
	if err := syncDirectory(l.dir); err != nil {
		_ = file.Close()
		return err
	}
	l.current = file
	l.currentPath = path
	l.currentBase = firstIndex
	l.currentSize = 0
	l.currentRecords = 0
	return nil
}

// Iterate replays all durable records in index order.
func (l *Log) Iterate(fn func(Record) error) error {
	return l.IterateFrom(0, fn)
}

// IterateFrom replays records whose index is greater than or equal to start.
func (l *Log) IterateFrom(start uint64, fn func(Record) error) error {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.closed {
		return ErrClosed
	}
	if start < l.baseIndex {
		start = l.baseIndex
	}
	paths, err := segmentPaths(l.dir)
	if err != nil {
		return err
	}
	firstSegment := 0
	startOffset := int64(0)
	checkpointPath := ""
	checkpointIndex := sort.Search(len(l.checkpoints), func(i int) bool {
		return l.checkpoints[i].index > start
	}) - 1
	if checkpointIndex >= 0 {
		checkpoint := l.checkpoints[checkpointIndex]
		startOffset = checkpoint.offset
		checkpointPath = checkpoint.path
		found := false
		for i, path := range paths {
			if path == checkpoint.path {
				firstSegment = i
				found = true
				break
			}
		}
		if !found {
			return fmt.Errorf("wal: checkpoint segment %s is missing", checkpoint.path)
		}
	}
	for _, path := range paths[firstSegment:] {
		file, err := os.Open(path)
		if err != nil {
			return fmt.Errorf("wal: open segment for replay: %w", err)
		}
		if checkpointPath != "" && path == checkpointPath {
			if _, err := file.Seek(startOffset, io.SeekStart); err != nil {
				_ = file.Close()
				return fmt.Errorf("wal: seek checkpoint: %w", err)
			}
		}
		err = iterateFile(file, start, fn)
		closeErr := file.Close()
		if err != nil {
			return err
		}
		if closeErr != nil {
			return fmt.Errorf("wal: close replay segment: %w", closeErr)
		}
	}
	return nil
}

// TruncateBefore advances the logical base index and deletes segments that end
// before the segment containing index. The segment containing index is retained
// so records after index remain replayable.
func (l *Log) TruncateBefore(index uint64) error {
	if index == 0 {
		return fmt.Errorf("wal: truncate index must be positive")
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrClosed
	}
	if l.writeErr != nil {
		return l.writeErr
	}
	if index < l.baseIndex {
		return fmt.Errorf("wal: base index cannot move backwards from %d to %d", l.baseIndex, index)
	}
	if index > l.nextIndex {
		return fmt.Errorf("wal: truncate index %d beyond next index %d", index, l.nextIndex)
	}
	if err := writeBaseIndex(l.dir, index); err != nil {
		return err
	}
	l.baseIndex = index

	paths, err := segmentPaths(l.dir)
	if err != nil {
		return err
	}
	if len(paths) == 0 {
		return nil
	}
	keep := 0
	for i, path := range paths {
		base, err := parseSegmentBase(path)
		if err != nil {
			return err
		}
		if base <= index {
			keep = i
		}
	}
	keptPaths := make(map[string]struct{}, len(paths)-keep)
	for _, path := range paths[keep:] {
		keptPaths[path] = struct{}{}
	}
	for _, path := range paths[:keep] {
		if path == l.currentPath {
			return fmt.Errorf("wal: refusing to truncate active segment")
		}
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("wal: remove segment %s: %w", filepath.Base(path), err)
		}
	}
	if err := syncDirectory(l.dir); err != nil {
		return err
	}

	filtered := l.checkpoints[:0]
	for _, checkpoint := range l.checkpoints {
		if _, ok := keptPaths[checkpoint.path]; ok {
			filtered = append(filtered, checkpoint)
		}
	}
	l.checkpoints = filtered
	return nil
}

func iterateFile(file *os.File, start uint64, fn func(Record) error) error {
	reader := acquireReader(file)
	defer releaseReader(reader)
	for {
		record, _, err := readRecord(reader)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if record.Index < start {
			continue
		}
		if err := fn(record); err != nil {
			if errors.Is(err, ErrStopIteration) {
				return nil
			}
			return err
		}
	}
}

func (l *Log) LastIndex() (uint64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return 0, ErrClosed
	}
	return l.nextIndex - 1, nil
}

func (l *Log) BaseIndex() (uint64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return 0, ErrClosed
	}
	return l.baseIndex, nil
}

func (l *Log) Sync() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrClosed
	}
	if l.writeErr != nil {
		return l.writeErr
	}
	if l.current == nil {
		return nil
	}
	if err := syncData(l.current); err != nil {
		l.writeErr = fmt.Errorf("wal: sync: %w", err)
		return l.writeErr
	}
	return nil
}

func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil
	}
	l.closed = true
	var result error
	if l.current != nil && l.writeErr == nil {
		if err := syncData(l.current); err != nil {
			result = fmt.Errorf("wal: final sync: %w", err)
		}
	}
	if l.current != nil {
		if err := l.current.Close(); err != nil && result == nil {
			result = fmt.Errorf("wal: close active segment: %w", err)
		}
		l.current = nil
	}
	if l.lock != nil {
		if err := l.lock.Close(); err != nil && result == nil {
			result = fmt.Errorf("wal: release directory lock: %w", err)
		}
		l.lock = nil
	}
	return result
}

func scanSegment(path string, repairTail bool) (segmentScan, error) {
	file, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		return segmentScan{}, fmt.Errorf("wal: open segment: %w", err)
	}
	defer file.Close()

	var (
		lastIndex   uint64
		offset      int64
		records     int
		checkpoints []checkpoint
	)
	reader := acquireReader(file)
	defer releaseReader(reader)
	for {
		record, size, err := readRecord(reader)
		if errors.Is(err, io.EOF) {
			return segmentScan{
				lastIndex:   lastIndex,
				size:        offset,
				records:     records,
				checkpoints: checkpoints,
			}, nil
		}
		if errors.Is(err, ErrIncompleteTail) {
			if !repairTail {
				return segmentScan{}, err
			}
			if err := file.Truncate(offset); err != nil {
				return segmentScan{}, fmt.Errorf("wal: truncate incomplete tail: %w", err)
			}
			if err := file.Sync(); err != nil {
				return segmentScan{}, fmt.Errorf("wal: sync repaired tail: %w", err)
			}
			return segmentScan{
				lastIndex:   lastIndex,
				size:        offset,
				records:     records,
				checkpoints: checkpoints,
			}, nil
		}
		if err != nil {
			return segmentScan{}, fmt.Errorf("wal: scan %s at offset %d: %w", filepath.Base(path), offset, err)
		}
		if offset > 0 && record.Index <= lastIndex {
			return segmentScan{}, fmt.Errorf("%w: non-monotonic index %d after %d", ErrCorrupt, record.Index, lastIndex)
		}
		if records%checkpointInterval == 0 {
			checkpoints = append(checkpoints, checkpoint{
				index:  record.Index,
				path:   path,
				offset: offset,
			})
		}
		lastIndex = record.Index
		offset += size
		records++
	}
}

func acquireReader(file *os.File) *bufio.Reader {
	reader := readerPool.Get().(*bufio.Reader)
	reader.Reset(file)
	return reader
}

func releaseReader(reader *bufio.Reader) {
	reader.Reset(nil)
	readerPool.Put(reader)
}

func writeFull(file *os.File, data []byte) error {
	for len(data) > 0 {
		n, err := file.Write(data)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}

func segmentPaths(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("wal: list directory: %w", err)
	}
	paths := make([]string, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), segmentSuffix) {
			continue
		}
		if _, err := parseSegmentBase(entry.Name()); err != nil {
			continue
		}
		paths = append(paths, filepath.Join(dir, entry.Name()))
	}
	sort.Strings(paths)
	return paths, nil
}

func segmentName(firstIndex uint64) string {
	return fmt.Sprintf("%020d%s", firstIndex, segmentSuffix)
}

func parseSegmentBase(path string) (uint64, error) {
	name := filepath.Base(path)
	if !strings.HasSuffix(name, segmentSuffix) {
		return 0, fmt.Errorf("wal: invalid segment name %q", name)
	}
	base := strings.TrimSuffix(name, segmentSuffix)
	if len(base) != 20 {
		return 0, fmt.Errorf("wal: invalid segment name %q", base)
	}
	value, err := strconv.ParseUint(base, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("wal: invalid segment name %q: %w", base, err)
	}
	return value, nil
}

func syncDirectory(dir string) error {
	file, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("wal: open directory for sync: %w", err)
	}
	defer file.Close()
	if err := file.Sync(); err != nil {
		return fmt.Errorf("wal: sync directory: %w", err)
	}
	return nil
}

func readBaseIndex(dir string) (uint64, error) {
	path := filepath.Join(dir, baseIndexFile)
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("wal: read base index: %w", err)
	}
	if len(data) != 12 {
		return 0, fmt.Errorf("%w: file length %d", ErrInvalidBase, len(data))
	}
	index := binary.LittleEndian.Uint64(data[:8])
	if crc32.ChecksumIEEE(data[:8]) != binary.LittleEndian.Uint32(data[8:]) {
		return 0, fmt.Errorf("%w: checksum mismatch", ErrInvalidBase)
	}
	return index, nil
}

func writeBaseIndex(dir string, index uint64) error {
	data := make([]byte, 12)
	binary.LittleEndian.PutUint64(data[:8], index)
	binary.LittleEndian.PutUint32(data[8:], crc32.ChecksumIEEE(data[:8]))

	path := filepath.Join(dir, baseIndexFile)
	tempPath := path + ".tmp"
	file, err := os.OpenFile(tempPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("wal: create base index temp: %w", err)
	}
	if err := writeFull(file, data); err != nil {
		_ = file.Close()
		return fmt.Errorf("wal: write base index: %w", err)
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return fmt.Errorf("wal: sync base index: %w", err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("wal: close base index: %w", err)
	}
	if err := os.Rename(tempPath, path); err != nil {
		return fmt.Errorf("wal: publish base index: %w", err)
	}
	return syncDirectory(dir)
}
