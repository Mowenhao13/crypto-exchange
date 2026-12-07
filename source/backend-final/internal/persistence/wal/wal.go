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
	"sync/atomic"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/filelock"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/ringbuffer/mpsc"
)

const (
	DefaultMaxSegmentBytes    int64 = 64 << 20
	segmentSuffix                   = ".wal"
	checkpointInterval              = 256
	baseIndexFile                   = "wal.base"
	defaultWriteQueueCapacity       = 64
	defaultWriteBatchRecords        = 16 * 1024
	defaultWriteBatchBytes          = 16 << 20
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
	WriteQueueSize  int
	MaxBatchRecords int
	MaxBatchBytes   int64
	WriteMode       WriteMode
	syncFile        func(*os.File) error
}

func (o Options) normalized() Options {
	if o.MaxSegmentBytes <= 0 {
		o.MaxSegmentBytes = DefaultMaxSegmentBytes
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.WriteQueueSize <= 0 {
		o.WriteQueueSize = defaultWriteQueueCapacity
	}
	if o.MaxBatchRecords <= 0 {
		o.MaxBatchRecords = defaultWriteBatchRecords
	}
	if o.MaxBatchBytes <= 0 {
		o.MaxBatchBytes = defaultWriteBatchBytes
	}
	if o.WriteMode == "" {
		o.WriteMode = WriteModeAsync
	}
	if o.syncFile == nil {
		o.syncFile = syncData
	}
	return o
}

// Log is a segmented binary write-ahead log. AppendBatch writes all frames in a
// batch before performing one sync per touched segment. Durable appends are
// processed asynchronously by one writer goroutine.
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

	durableIndex atomic.Uint64

	submitMu       sync.RWMutex
	closing        bool
	closeErr       error
	requests       *mpsc.Queue[walWriteRequest]
	spaceAvailable chan struct{}
	failed         chan struct{}
	failOnce       sync.Once
	doneOnce       sync.Once
	done           chan struct{}

	batches uint64
	records uint64

	requestsTotal          uint64
	coalescedRequests      uint64
	payloadBytes           uint64
	physicalWriteBytes     uint64
	writeCalls             uint64
	writeDurationNS        uint64
	writeMaxNS             uint64
	syncCalls              uint64
	syncDurationNS         uint64
	syncMaxNS              uint64
	slowSync1ms            uint64
	slowSync10ms           uint64
	maxQueueDepth          uint64
	producerWaitCount      uint64
	producerWaitDurationNS uint64
}

// DetailedStats exposes low-overhead WAL writer and backpressure telemetry.
type DetailedStats struct {
	Batches                uint64
	Records                uint64
	Requests               uint64
	CoalescedRequests      uint64
	PayloadBytes           uint64
	PhysicalWriteBytes     uint64
	WriteCalls             uint64
	WriteDurationNS        uint64
	WriteMaxNS             uint64
	SyncCalls              uint64
	SyncDurationNS         uint64
	SyncMaxNS              uint64
	SlowSync1ms            uint64
	SlowSync10ms           uint64
	QueueDepth             uint64
	MaxQueueDepth          uint64
	ProducerWaitCount      uint64
	ProducerWaitDurationNS uint64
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
		dir:            dir,
		opt:            options,
		nextIndex:      nextIndex,
		baseIndex:      baseIndex,
		checkpoints:    checkpoints,
		lock:           lock,
		requests:       mpsc.New[walWriteRequest](uint64(options.WriteQueueSize)),
		spaceAvailable: make(chan struct{}, 1),
		failed:         make(chan struct{}),
		done:           make(chan struct{}),
	}
	log.durableIndex.Store(lastIndex)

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
	if options.WriteMode == WriteModeAsync {
		go log.run()
	}
	return log, nil
}

func (l *Log) flushWriteBuffer() error {
	if len(l.writeBuf) == 0 {
		return nil
	}
	started := time.Now()
	if err := writeFull(l.current, l.writeBuf); err != nil {
		l.recordWriteDuration(started)
		return fmt.Errorf("wal: append: %w", err)
	}
	l.recordPhysicalWrite(started, len(l.writeBuf))
	l.currentSize += int64(len(l.writeBuf))
	l.writeBuf = l.writeBuf[:0]
	return nil
}

func (l *Log) rotate(firstIndex uint64) error {
	if l.current != nil {
		if err := l.syncCurrent(); err != nil {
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

func (l *Log) syncCurrent() error {
	started := time.Now()
	err := l.opt.syncFile(l.current)
	duration := uint64(time.Since(started))
	atomic.AddUint64(&l.syncCalls, 1)
	atomic.AddUint64(&l.syncDurationNS, duration)
	updateAtomicMax(&l.syncMaxNS, duration)
	if duration >= uint64(time.Millisecond) {
		atomic.AddUint64(&l.slowSync1ms, 1)
	}
	if duration >= uint64(10*time.Millisecond) {
		atomic.AddUint64(&l.slowSync10ms, 1)
	}
	return err
}

func (l *Log) recordWriteDuration(started time.Time) {
	duration := uint64(time.Since(started))
	atomic.AddUint64(&l.writeCalls, 1)
	atomic.AddUint64(&l.writeDurationNS, duration)
	updateAtomicMax(&l.writeMaxNS, duration)
}

func (l *Log) recordPhysicalWrite(started time.Time, bytes int) {
	l.recordWriteDuration(started)
	atomic.AddUint64(&l.physicalWriteBytes, uint64(bytes))
}

func (l *Log) recordCommittedGroup(group []walWriteRequest) {
	atomic.AddUint64(&l.batches, 1)
	atomic.AddUint64(&l.requestsTotal, uint64(len(group)))
	if len(group) > 1 {
		atomic.AddUint64(&l.coalescedRequests, uint64(len(group)-1))
	}
	var records uint64
	var payloadBytes uint64
	for i := range group {
		records += uint64(group[i].records)
		payloadBytes += uint64(group[i].bytes)
	}
	atomic.AddUint64(&l.records, records)
	atomic.AddUint64(&l.payloadBytes, payloadBytes)
}

func updateAtomicMax(target *uint64, value uint64) {
	for {
		current := atomic.LoadUint64(target)
		if value <= current || atomic.CompareAndSwapUint64(target, current, value) {
			return
		}
	}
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

// DurableIndex returns the highest index covered by a successful sync. It is
// lock-free and intended for an in-process read-only follower.
func (l *Log) DurableIndex() uint64 {
	return l.durableIndex.Load()
}

func (l *Log) BaseIndex() (uint64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return 0, ErrClosed
	}
	return l.baseIndex, nil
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
