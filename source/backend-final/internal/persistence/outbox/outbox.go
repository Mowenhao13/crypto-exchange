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
)

var (
	ErrInvalidCursor    = errors.New("outbox: invalid cursor")
	ErrNonSequentialAck = errors.New("outbox: non-sequential acknowledgement")
	ErrInvalidLimit     = errors.New("outbox: invalid read limit")
	ErrLocked           = filelock.ErrLocked
)

const defaultPollInterval = 10 * time.Millisecond
const defaultCursorPersistInterval = 250 * time.Millisecond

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

	cursorMu        sync.Mutex
	cursor          uint64
	persistedCursor uint64
	cursorDirty     bool
	lastCursorWrite time.Time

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
	lastIndex, err := log.LastIndex()
	if err != nil {
		_ = log.Close()
		_ = lock.Close()
		return nil, err
	}
	if cursor > lastIndex {
		_ = log.Close()
		_ = lock.Close()
		return nil, fmt.Errorf("%w: cursor %d is beyond last index %d", ErrInvalidCursor, cursor, lastIndex)
	}
	follower, err := wal.NewFollower(filepath.Join(dir, "events"), cursor+1)
	if err != nil {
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
			if err := writeCursor(path, lastIndex); err != nil {
				return nil, err
			}
			index = lastIndex
		}
	}
	cursor := &Cursor{
		outbox:         o,
		name:           name,
		path:           path,
		index:          index,
		persistedIndex: index,
	}
	cursor.follower, err = wal.NewFollower(filepath.Join(o.dir, "events"), index+1)
	if err != nil {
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
	return c.outbox.readFollowerBatch(ctx, c.follower, limit)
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
	if err := writeCursor(c.path, c.index); err != nil {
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
		records, err := o.readFollowerBatch(ctx, o.follower, 64)
		if err != nil {
			return processed, err
		}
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
		records, err := o.readFollowerBatch(ctx, o.follower, limit)
		if err != nil {
			return processed, err
		}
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

	records := make([]Record, 0, limit)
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
	if err := writeCursor(cursorPath(o.dir), index); err != nil {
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

func readCursor(path string) (uint64, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("outbox: read cursor: %w", err)
	}
	if len(data) != 12 {
		return 0, fmt.Errorf("%w: cursor file length %d", ErrInvalidCursor, len(data))
	}
	index := binary.LittleEndian.Uint64(data[:8])
	if crc32.ChecksumIEEE(data[:8]) != binary.LittleEndian.Uint32(data[8:]) {
		return 0, fmt.Errorf("%w: cursor checksum mismatch", ErrInvalidCursor)
	}
	return index, nil
}

func writeCursor(path string, index uint64) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("outbox: create cursor directory: %w", err)
	}

	data := make([]byte, 12)
	binary.LittleEndian.PutUint64(data[:8], index)
	binary.LittleEndian.PutUint32(data[8:], crc32.ChecksumIEEE(data[:8]))

	tempPath := path + ".tmp"
	file, err := os.OpenFile(tempPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("outbox: create cursor temp: %w", err)
	}
	if err := writeFull(file, data); err != nil {
		_ = file.Close()
		return fmt.Errorf("outbox: write cursor temp: %w", err)
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return fmt.Errorf("outbox: sync cursor temp: %w", err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("outbox: close cursor temp: %w", err)
	}
	if err := os.Rename(tempPath, path); err != nil {
		return fmt.Errorf("outbox: replace cursor: %w", err)
	}
	if err := syncDirectory(dir); err != nil {
		return err
	}
	return nil
}

func writeFull(file *os.File, data []byte) error {
	for len(data) > 0 {
		n, err := file.Write(data)
		if err != nil {
			return err
		}
		if n == 0 {
			return errors.New("short write")
		}
		data = data[n:]
	}
	return nil
}

func syncDirectory(dir string) error {
	file, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("outbox: open directory for sync: %w", err)
	}
	defer file.Close()
	if err := file.Sync(); err != nil {
		return fmt.Errorf("outbox: sync directory: %w", err)
	}
	return nil
}
