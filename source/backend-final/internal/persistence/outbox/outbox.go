package outbox

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/filelock"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/wal"
	"golang.org/x/sys/unix"
)

var (
	ErrInvalidCursor    = errors.New("outbox: invalid cursor")
	ErrNonSequentialAck = errors.New("outbox: non-sequential acknowledgement")
	ErrInvalidLimit     = errors.New("outbox: invalid read limit")
	ErrLocked           = filelock.ErrLocked
)

const defaultPollInterval = 10 * time.Millisecond
const defaultCursorPersistInterval = time.Second
const (
	cursorSlotSize = 32
	cursorFileSize = 2 * cursorSlotSize
)

type Options struct {
	WAL          wal.Options
	PollInterval time.Duration
}

// Record is one durable event delivery candidate.
type Record struct {
	Index     uint64
	Timestamp int64
	Event     engine.Event
}

type Handler func(context.Context, Record) error

type BatchHandler func(context.Context, []Record) error

// Outbox stores events until its independent consumers acknowledge them.
// Delivery is at least once: a crash after handler success and before cursor
// persistence causes the same record to be delivered again.
type Outbox struct {
	dir    string
	log    *wal.Log
	lock   *filelock.Lock
	poll   time.Duration
	wakeMu sync.Mutex
	wake   chan struct{}

	follower *wal.Follower
	readBuf  []Record

	cursorMu        sync.Mutex
	cursor          uint64
	persistedCursor uint64
	cursorDirty     bool
	lastCursorWrite time.Time
	cursorFile      *cursorFile

	namedCursorMu sync.Mutex
	namedCursors  map[string]*Cursor

	consumeMu sync.Mutex
	readMu    sync.Mutex
	truncMu   sync.Mutex
	truncated time.Time
}

// Cursor is an independent durable reader over the same outbox WAL. It allows
// consumers such as account clearing and Kafka dispatch to advance separately.
type Cursor struct {
	outbox *Outbox
	name   string
	path   string

	mu             sync.Mutex
	readMu         sync.Mutex
	index          uint64
	persistedIndex uint64
	indexDirty     bool
	lastWrite      time.Time
	follower       *wal.Follower
	readBuf        []Record
	cursorFile     *cursorFile
}

func Open(dir string, options Options) (*Outbox, error) {
	if dir == "" {
		return nil, fmt.Errorf("outbox: directory must not be empty")
	}
	if options.PollInterval <= 0 {
		options.PollInterval = defaultPollInterval
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("outbox: create directory: %w", err)
	}
	lock, err := filelock.Acquire(dir, "outbox.lock")
	if err != nil {
		return nil, err
	}

	log, err := wal.Open(filepath.Join(dir, "events"), options.WAL)
	if err != nil {
		_ = lock.Close()
		return nil, err
	}
	cursor, err := readCursor(cursorPath(dir))
	if err != nil {
		_ = log.Close()
		_ = lock.Close()
		return nil, err
	}
	cursorFile, err := openCursorFile(cursorPath(dir), cursor)
	if err != nil {
		_ = log.Close()
		_ = lock.Close()
		return nil, err
	}
	lastIndex, err := log.LastIndex()
	if err != nil {
		_ = cursorFile.Close()
		_ = log.Close()
		_ = lock.Close()
		return nil, err
	}
	if cursor > lastIndex {
		_ = cursorFile.Close()
		_ = log.Close()
		_ = lock.Close()
		return nil, fmt.Errorf("%w: cursor %d is beyond last index %d", ErrInvalidCursor, cursor, lastIndex)
	}
	follower, err := wal.NewFollower(filepath.Join(dir, "events"), cursor+1)
	if err != nil {
		_ = cursorFile.Close()
		_ = log.Close()
		_ = lock.Close()
		return nil, fmt.Errorf("outbox: initialize follower: %w", err)
	}

	return &Outbox{
		dir:             dir,
		log:             log,
		lock:            lock,
		poll:            options.PollInterval,
		wake:            make(chan struct{}),
		follower:        follower,
		namedCursors:    make(map[string]*Cursor),
		cursor:          cursor,
		persistedCursor: cursor,
		cursorFile:      cursorFile,
	}, nil
}

func (o *Outbox) Append(event engine.Event) (uint64, error) {
	payload, err := encodeEvent(event)
	if err != nil {
		return 0, err
	}
	future, err := o.log.Append(context.Background(), payload)
	if err != nil {
		return 0, err
	}
	indexes, err := future.Wait(context.Background())
	if err != nil {
		return 0, err
	}
	o.signal()
	return indexes[0], nil
}

func (o *Outbox) AppendBatch(events []engine.Event) ([]uint64, error) {
	payloads := make([][]byte, len(events))
	for i, event := range events {
		payload, err := encodeEvent(event)
		if err != nil {
			return nil, err
		}
		payloads[i] = payload
	}
	future, err := o.log.AppendBatch(context.Background(), wal.Batch{Payloads: payloads})
	if err != nil {
		return nil, err
	}
	indexes, err := future.Wait(context.Background())
	if err != nil {
		return nil, err
	}
	if len(indexes) > 0 {
		o.signal()
	}
	return indexes, nil
}

// ReadAfter returns at most limit records whose indexes are greater than after.
func (o *Outbox) ReadAfter(after uint64, limit int) ([]Record, error) {
	if limit < 1 {
		return nil, ErrInvalidLimit
	}

	o.readMu.Lock()
	defer o.readMu.Unlock()

	records := make([]Record, 0, limit)
	err := o.log.IterateFrom(after+1, func(record wal.Record) error {
		event, err := decodeEvent(record.Data)
		if err != nil {
			return fmt.Errorf("outbox: decode WAL index %d: %w", record.Index, err)
		}
		records = append(records, Record{
			Index:     record.Index,
			Timestamp: record.Timestamp,
			Event:     event,
		})
		if len(records) == limit {
			return wal.ErrStopIteration
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return records, nil
}

// OpenCursor returns a named durable reader. On first use, initializeAtLatest
// starts after all records already present; this is useful when enabling a new
// downstream without replaying historical local events.
func (o *Outbox) OpenCursor(name string, initializeAtLatest bool) (*Cursor, error) {
	if err := validateCursorName(name); err != nil {
		return nil, err
	}
	path := filepath.Join(o.dir, "cursors", name)
	index, err := readCursor(path)
	if err != nil {
		return nil, err
	}
	if _, statErr := os.Stat(path); statErr != nil {
		if !errors.Is(statErr, os.ErrNotExist) {
			return nil, fmt.Errorf("outbox: stat named cursor: %w", statErr)
		}
		if initializeAtLatest {
			lastIndex, err := o.LastIndex()
			if err != nil {
				return nil, err
			}
			cursorFile, err := openCursorFile(path, 0)
			if err != nil {
				return nil, err
			}
			if err := cursorFile.Write(lastIndex); err != nil {
				_ = cursorFile.Close()
				return nil, err
			}
			if err := cursorFile.Close(); err != nil {
				return nil, err
			}
			index = lastIndex
		}
	}
	cursorFile, err := openCursorFile(path, index)
	if err != nil {
		return nil, err
	}
	cursor := &Cursor{
		outbox:         o,
		name:           name,
		path:           path,
		index:          index,
		persistedIndex: index,
		cursorFile:     cursorFile,
	}
	cursor.follower, err = wal.NewFollower(filepath.Join(o.dir, "events"), index+1)
	if err != nil {
		_ = cursorFile.Close()
		return nil, fmt.Errorf("outbox: initialize cursor follower: %w", err)
	}
	o.namedCursorMu.Lock()
	o.namedCursors[name] = cursor
	o.namedCursorMu.Unlock()
	return cursor, nil
}

func (c *Cursor) Name() string {
	return c.name
}

func (c *Cursor) Index() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.index
}

func (c *Cursor) ReadAfter(limit int) ([]Record, error) {
	return c.outbox.ReadAfter(c.Index(), limit)
}

// ReadNext reads from the cursor's retained sequential WAL position. It is the
// hot-path replacement for repeatedly calling ReadAfter with the last durable
// cursor position.
func (c *Cursor) ReadNext(ctx context.Context, limit int) ([]Record, error) {
	if limit < 1 {
		return nil, ErrInvalidLimit
	}
	c.readMu.Lock()
	defer c.readMu.Unlock()

	index := c.Index()
	if c.follower == nil || c.follower.NextIndex() == 0 ||
		c.follower.NextIndex()-1 < index {
		follower, err := wal.NewFollower(filepath.Join(c.outbox.dir, "events"), index+1)
		if err != nil {
			return nil, fmt.Errorf("outbox: reset cursor follower: %w", err)
		}
		c.follower = follower
	}
	records, err := c.outbox.readFollowerBatch(ctx, c.follower, limit, c.readBuf[:0])
	if err == nil {
		c.readBuf = records[:0]
	}
	return records, err
}

func (c *Cursor) AckThrough(index uint64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ackThroughLocked(index, true)
}

func (c *Cursor) AckThroughFast(index uint64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ackThroughLocked(index, false)
}

func (c *Cursor) ackThroughLocked(index uint64, force bool) error {
	if index <= c.index {
		return nil
	}
	lastIndex, err := c.outbox.LastIndex()
	if err != nil {
		return err
	}
	if index > lastIndex {
		return fmt.Errorf("%w: index %d is beyond last index %d", ErrInvalidCursor, index, lastIndex)
	}
	c.index = index
	c.indexDirty = c.persistedIndex != index
	if c.indexDirty && (force ||
		c.lastWrite.IsZero() ||
		time.Since(c.lastWrite) >= defaultCursorPersistInterval) {
		return c.persistLocked()
	}
	return nil
}

func (c *Cursor) persistLocked() error {
	if !c.indexDirty {
		return nil
	}
	if err := c.cursorFile.Write(c.index); err != nil {
		return err
	}
	c.persistedIndex = c.index
	c.indexDirty = false
	c.lastWrite = time.Now()
	return nil
}

func validateCursorName(name string) error {
	if name == "" || len(name) > 128 {
		return fmt.Errorf("outbox: invalid cursor name %q", name)
	}
	for _, char := range name {
		if (char < 'a' || char > 'z') &&
			(char < 'A' || char > 'Z') &&
			(char < '0' || char > '9') &&
			char != '-' &&
			char != '_' {
			return fmt.Errorf("outbox: invalid cursor name %q", name)
		}
	}
	return nil
}

func (o *Outbox) Drain(ctx context.Context, handler Handler) (int, error) {
	o.consumeMu.Lock()
	defer o.consumeMu.Unlock()

	processed := 0
	for {
		if err := ctx.Err(); err != nil {
			return processed, err
		}
		o.resetDefaultFollower()
		records, err := o.readFollowerBatch(ctx, o.follower, 64, o.readBuf[:0])
		if err != nil {
			return processed, err
		}
		o.readBuf = records[:0]
		if len(records) == 0 {
			return processed, nil
		}
		lastHandled := o.Cursor()
		for _, record := range records {
			if err := handler(ctx, record); err != nil {
				if lastHandled > o.Cursor() {
					if ackErr := o.AckThrough(lastHandled); ackErr != nil {
						return processed, ackErr
					}
				}
				return processed, err
			}
			lastHandled = record.Index
			processed++
		}
		if err := o.AckThroughFast(lastHandled); err != nil {
			return processed, err
		}
	}
}

// Run continuously drains records until the context is canceled. Handler
// failures terminate Run without advancing the failed record's cursor.
func (o *Outbox) Run(ctx context.Context, handler Handler) error {
	timer := time.NewTimer(o.poll)
	defer timer.Stop()

	for {
		processed, err := o.Drain(ctx, handler)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return err
			}
			return err
		}
		if processed > 0 {
			continue
		}

		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(o.poll)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-o.waitChannel():
		case <-timer.C:
		}
	}
}

// DrainBatch delivers one bounded batch and advances the default cursor only
// after the whole batch succeeds.
func (o *Outbox) DrainBatch(ctx context.Context, limit int, handler BatchHandler) (int, error) {
	if limit < 1 {
		return 0, ErrInvalidLimit
	}
	o.consumeMu.Lock()
	defer o.consumeMu.Unlock()

	processed := 0
	for {
		if err := ctx.Err(); err != nil {
			return processed, err
		}
		o.resetDefaultFollower()
		records, err := o.readFollowerBatch(ctx, o.follower, limit, o.readBuf[:0])
		if err != nil {
			return processed, err
		}
		o.readBuf = records[:0]
		if len(records) == 0 {
			return processed, nil
		}
		if err := handler(ctx, records); err != nil {
			return processed, err
		}
		if err := o.AckThroughFast(records[len(records)-1].Index); err != nil {
			return processed, err
		}
		processed += len(records)
	}
}

// RunBatch continuously drains bounded batches until the context is canceled.
func (o *Outbox) RunBatch(ctx context.Context, limit int, handler BatchHandler) error {
	timer := time.NewTimer(o.poll)
	defer timer.Stop()

	for {
		processed, err := o.DrainBatch(ctx, limit, handler)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return err
			}
			return err
		}
		if processed > 0 {
			continue
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(o.poll)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-o.waitChannel():
		case <-timer.C:
		}
	}
}

func (o *Outbox) Ack(index uint64) error {
	o.cursorMu.Lock()
	defer o.cursorMu.Unlock()

	if index <= o.cursor {
		return nil
	}
	if index != o.cursor+1 {
		return fmt.Errorf("%w: cursor=%d index=%d", ErrNonSequentialAck, o.cursor, index)
	}
	return o.persistCursorLocked(index)
}

// AckThrough advances the cursor across a batch that was completely handled.
func (o *Outbox) AckThrough(index uint64) error {
	o.cursorMu.Lock()
	defer o.cursorMu.Unlock()
	return o.ackThroughLocked(index, true)
}

func (o *Outbox) AckThroughFast(index uint64) error {
	o.cursorMu.Lock()
	defer o.cursorMu.Unlock()
	return o.ackThroughLocked(index, false)
}

func (o *Outbox) ackThroughLocked(index uint64, force bool) error {
	if index <= o.cursor {
		return nil
	}
	o.cursor = index
	o.cursorDirty = o.persistedCursor != index
	if o.cursorDirty && (force ||
		o.lastCursorWrite.IsZero() ||
		time.Since(o.lastCursorWrite) >= defaultCursorPersistInterval) {
		return o.persistCursorLocked(index)
	}
	return nil
}

func (o *Outbox) Cursor() uint64 {
	o.cursorMu.Lock()
	defer o.cursorMu.Unlock()
	return o.cursor
}

// TruncateConsumed removes WAL segments below the slowest durable consumer.
// It includes the default cursor and every named cursor in the outbox.
func (o *Outbox) TruncateConsumed() error {
	o.truncMu.Lock()
	defer o.truncMu.Unlock()
	return o.truncateConsumedLocked()
}

func (o *Outbox) TruncateConsumedThrottled(interval time.Duration) error {
	if interval <= 0 {
		return o.TruncateConsumed()
	}
	o.truncMu.Lock()
	defer o.truncMu.Unlock()
	if !o.truncated.IsZero() && time.Since(o.truncated) < interval {
		return nil
	}
	return o.truncateConsumedLocked()
}

func (o *Outbox) truncateConsumedLocked() error {
	if err := o.flushCursorsLocked(); err != nil {
		return err
	}
	minimum := o.Cursor()
	o.namedCursorMu.Lock()
	cursors := make([]*Cursor, 0, len(o.namedCursors))
	for _, cursor := range o.namedCursors {
		cursors = append(cursors, cursor)
	}
	o.namedCursorMu.Unlock()
	for _, cursor := range cursors {
		index := cursor.Index()
		if index < minimum {
			minimum = index
		}
	}
	if minimum == 0 {
		return nil
	}
	base, err := o.log.BaseIndex()
	if err != nil {
		return err
	}
	if minimum+1 <= base {
		o.truncated = time.Now()
		return nil
	}

	o.readMu.Lock()
	defer o.readMu.Unlock()
	if err := o.log.TruncateBefore(minimum + 1); err != nil {
		return fmt.Errorf("outbox: truncate consumed WAL: %w", err)
	}
	o.truncated = time.Now()
	return nil
}

func (o *Outbox) LastIndex() (uint64, error) {
	return o.log.LastIndex()
}

func (o *Outbox) Close() error {
	cursorErr := o.flushCursors()
	if o.cursorFile != nil {
		if err := o.cursorFile.Close(); err != nil && cursorErr == nil {
			cursorErr = err
		}
	}
	o.namedCursorMu.Lock()
	cursors := make([]*Cursor, 0, len(o.namedCursors))
	for _, cursor := range o.namedCursors {
		cursors = append(cursors, cursor)
	}
	o.namedCursorMu.Unlock()
	for _, cursor := range cursors {
		if cursor.cursorFile == nil {
			continue
		}
		if err := cursor.cursorFile.Close(); err != nil && cursorErr == nil {
			cursorErr = err
		}
	}
	followerErr := error(nil)
	if o.follower != nil {
		followerErr = o.follower.Close()
	}
	logErr := o.log.Close()
	lockErr := o.lock.Close()
	if cursorErr != nil {
		return cursorErr
	}
	if followerErr != nil {
		return followerErr
	}
	if logErr != nil {
		return logErr
	}
	return lockErr
}

func (o *Outbox) readFollowerBatch(
	ctx context.Context,
	follower *wal.Follower,
	limit int,
	dst ...[]Record,
) ([]Record, error) {
	if follower == nil {
		return nil, errors.New("outbox: follower is not initialized")
	}
	start := follower.NextIndex()
	durable := o.log.DurableIndex()
	if durable < start {
		return nil, nil
	}
	maxIndex := durable
	if remaining := uint64(limit); durable-start >= remaining {
		maxIndex = start + remaining - 1
	}

	want := int(min(uint64(limit), durable-start+1))
	var records []Record
	if len(dst) > 0 {
		records = dst[0]
	}
	if cap(records) < want {
		records = make([]Record, 0, want)
	} else {
		clear(records)
		records = records[:0]
	}
	o.readMu.Lock()
	defer o.readMu.Unlock()
	_, err := follower.Poll(ctx, maxIndex, func(record wal.Record) error {
		event, err := decodeEvent(record.Data)
		if err != nil {
			return fmt.Errorf("outbox: decode WAL index %d: %w", record.Index, err)
		}
		records = append(records, Record{
			Index:     record.Index,
			Timestamp: record.Timestamp,
			Event:     event,
		})
		return nil
	})
	if err != nil {
		return nil, err
	}
	return records, nil
}

func (o *Outbox) resetDefaultFollower() {
	cursor := o.Cursor()
	if o.follower != nil && o.follower.NextIndex() == cursor+1 {
		return
	}
	follower, err := wal.NewFollower(filepath.Join(o.dir, "events"), cursor+1)
	if err == nil {
		o.follower = follower
	}
}

func (o *Outbox) signal() {
	o.wakeMu.Lock()
	close(o.wake)
	o.wake = make(chan struct{})
	o.wakeMu.Unlock()
}

func (o *Outbox) waitChannel() <-chan struct{} {
	o.wakeMu.Lock()
	channel := o.wake
	o.wakeMu.Unlock()
	return channel
}

func (o *Outbox) persistCursorLocked(index uint64) error {
	lastIndex, err := o.log.LastIndex()
	if err != nil {
		return err
	}
	if index > lastIndex {
		return fmt.Errorf("%w: index %d is beyond last index %d", ErrInvalidCursor, index, lastIndex)
	}
	if err := o.cursorFile.Write(index); err != nil {
		return err
	}
	o.cursor = index
	o.persistedCursor = index
	o.cursorDirty = false
	o.lastCursorWrite = time.Now()
	return nil
}

func (o *Outbox) flushCursors() error {
	o.cursorMu.Lock()
	defer o.cursorMu.Unlock()
	if err := o.persistCursorIfDirtyLocked(); err != nil {
		return err
	}
	o.namedCursorMu.Lock()
	cursors := make([]*Cursor, 0, len(o.namedCursors))
	for _, cursor := range o.namedCursors {
		cursors = append(cursors, cursor)
	}
	o.namedCursorMu.Unlock()
	for _, cursor := range cursors {
		cursor.mu.Lock()
		err := cursor.persistLocked()
		cursor.mu.Unlock()
		if err != nil {
			return err
		}
	}
	return nil
}

func (o *Outbox) flushCursorsLocked() error {
	o.cursorMu.Lock()
	if err := o.persistCursorIfDirtyLocked(); err != nil {
		o.cursorMu.Unlock()
		return err
	}
	o.cursorMu.Unlock()

	o.namedCursorMu.Lock()
	cursors := make([]*Cursor, 0, len(o.namedCursors))
	for _, cursor := range o.namedCursors {
		cursors = append(cursors, cursor)
	}
	o.namedCursorMu.Unlock()
	for _, cursor := range cursors {
		cursor.mu.Lock()
		err := cursor.persistLocked()
		cursor.mu.Unlock()
		if err != nil {
			return err
		}
	}
	return nil
}

func (o *Outbox) persistCursorIfDirtyLocked() error {
	if !o.cursorDirty {
		return nil
	}
	return o.persistCursorLocked(o.cursor)
}

func cursorPath(dir string) string {
	return filepath.Join(dir, "cursor")
}

type cursorFile struct {
	file       *os.File
	generation uint64
}

func readCursor(path string) (uint64, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("outbox: read cursor: %w", err)
	}
	if len(data) == 12 {
		index := binary.LittleEndian.Uint64(data[:8])
		if crc32.ChecksumIEEE(data[:8]) != binary.LittleEndian.Uint32(data[8:]) {
			return 0, fmt.Errorf("%w: cursor checksum mismatch", ErrInvalidCursor)
		}
		return index, nil
	}
	_, index, ok := latestCursorSlot(data)
	if !ok {
		return 0, fmt.Errorf("%w: cursor file length %d has no valid slot", ErrInvalidCursor, len(data))
	}
	return index, nil
}

func latestCursorSlot(data []byte) (generation, index uint64, ok bool) {
	ok = false
	for slot := 0; slot < 2; slot++ {
		offset := slot * cursorSlotSize
		if len(data)-offset < cursorSlotSize {
			continue
		}
		payload := data[offset : offset+16]
		if crc32.ChecksumIEEE(payload) != binary.LittleEndian.Uint32(data[offset+16:offset+20]) {
			continue
		}
		slotGeneration := binary.LittleEndian.Uint64(payload[:8])
		if slotGeneration == 0 {
			continue
		}
		if !ok || slotGeneration > generation {
			generation = slotGeneration
			index = binary.LittleEndian.Uint64(payload[8:16])
			ok = true
		}
	}
	return generation, index, ok
}

func openCursorFile(path string, initialIndex uint64) (*cursorFile, error) {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("outbox: create cursor directory: %w", err)
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("outbox: open cursor file: %w", err)
	}
	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("outbox: stat cursor file: %w", err)
	}
	generation := uint64(0)
	if info.Size() >= cursorFileSize {
		data := make([]byte, cursorFileSize)
		if _, err := file.ReadAt(data, 0); err != nil {
			_ = file.Close()
			return nil, fmt.Errorf("outbox: read cursor slots: %w", err)
		}
		generation, _, _ = latestCursorSlot(data)
	}
	if info.Size() < cursorFileSize {
		if err := file.Truncate(cursorFileSize); err != nil {
			_ = file.Close()
			return nil, fmt.Errorf("outbox: initialize cursor file: %w", err)
		}
	}
	cursor := &cursorFile{file: file, generation: generation}
	if generation == 0 {
		if err := cursor.Write(initialIndex); err != nil {
			_ = file.Close()
			return nil, err
		}
	}
	return cursor, nil
}

func (c *cursorFile) Write(index uint64) error {
	if c == nil || c.file == nil {
		return errors.New("outbox: cursor file is closed")
	}
	c.generation++
	slot := int(c.generation % 2)
	data := make([]byte, cursorSlotSize)
	binary.LittleEndian.PutUint64(data[:8], c.generation)
	binary.LittleEndian.PutUint64(data[8:16], index)
	binary.LittleEndian.PutUint32(data[16:20], crc32.ChecksumIEEE(data[:16]))
	if _, err := c.file.WriteAt(data, int64(slot*cursorSlotSize)); err != nil {
		return fmt.Errorf("outbox: write cursor slot: %w", err)
	}
	if err := unix.Fdatasync(int(c.file.Fd())); err != nil {
		return fmt.Errorf("outbox: data-sync cursor slot: %w", err)
	}
	return nil
}

func (c *cursorFile) Close() error {
	if c == nil || c.file == nil {
		return nil
	}
	err := c.file.Close()
	c.file = nil
	if err != nil {
		return fmt.Errorf("outbox: close cursor file: %w", err)
	}
	return nil
}
