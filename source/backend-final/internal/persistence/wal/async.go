package wal

import (
	"context"
	"fmt"
	"runtime"
	"sync/atomic"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/ringbuffer/mpsc"
)

// WriteMode controls where fdatasync runs.
type WriteMode string

const (
	WriteModeAsync  WriteMode = "async"
	WriteModeInline WriteMode = "inline"
)

// Batch transfers ownership of payloads to the WAL. Payload bytes and the outer
// slice must not be modified after AppendBatch accepts the batch. Release, when
// non-nil, is called exactly once after the batch reaches a terminal state.
type Batch struct {
	Payloads    [][]byte
	Release     func(error)
	SkipIndexes bool
}

// AppendFuture completes only after the batch is durable or permanently fails.
type AppendFuture struct {
	done    chan struct{}
	indexes []uint64
	err     error
	release func(error)
}

func newAppendFuture(release func(error)) *AppendFuture {
	return &AppendFuture{
		done:    make(chan struct{}),
		release: release,
	}
}

// Done is closed when the batch reaches a terminal state.
func (f *AppendFuture) Done() <-chan struct{} {
	return f.done
}

// Wait returns the durable indexes assigned to the batch. Once the batch has
// been accepted, canceling ctx only stops the caller from waiting; it does not
// cancel the WAL write.
func (f *AppendFuture) Wait(ctx context.Context) ([]uint64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-f.done:
		return f.indexes, f.err
	default:
	}
	select {
	case <-f.done:
		return f.indexes, f.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (f *AppendFuture) complete(indexes []uint64, err error) {
	f.indexes = indexes
	f.err = err
	if f.release != nil {
		f.release(err)
	}
	close(f.done)
}

type walWriteRequest struct {
	close       bool
	skipIndexes bool
	payloads    [][]byte
	future      *AppendFuture
	records     int
	bytes       int64
}

// Append submits one payload and returns a durability future.
func (l *Log) Append(ctx context.Context, payload []byte) (*AppendFuture, error) {
	return l.AppendBatch(ctx, Batch{Payloads: [][]byte{payload}})
}

// AppendBatch submits encoded payloads in order. Submission only reserves a
// bounded queue slot; all frames become visible after one covering fdatasync.
func (l *Log) AppendBatch(ctx context.Context, batch Batch) (*AppendFuture, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(batch.Payloads) == 0 {
		future := newAppendFuture(batch.Release)
		future.complete([]uint64{}, nil)
		return future, nil
	}

	var payloadBytes int64
	for _, payload := range batch.Payloads {
		if len(payload) > maxPayloadSize {
			return nil, ErrPayloadTooLarge
		}
		payloadBytes += int64(len(payload))
	}

	future := newAppendFuture(batch.Release)
	request := walWriteRequest{
		skipIndexes: batch.SkipIndexes,
		payloads:    batch.Payloads,
		future:      future,
		records:     len(batch.Payloads),
		bytes:       payloadBytes,
	}
	if l.opt.WriteMode == WriteModeInline {
		return l.appendBatchInline(ctx, request)
	}

	l.submitMu.RLock()
	select {
	case <-l.failed:
		l.submitMu.RUnlock()
		return nil, l.failedError()
	default:
	}
	if l.closing {
		l.submitMu.RUnlock()
		return nil, ErrClosed
	}
	err := l.enqueue(ctx, request)
	l.submitMu.RUnlock()
	if err != nil {
		return nil, err
	}
	return future, nil
}

func (l *Log) appendBatchInline(ctx context.Context, request walWriteRequest) (*AppendFuture, error) {
	l.submitMu.RLock()
	defer l.submitMu.RUnlock()
	select {
	case <-l.failed:
		return nil, l.failedError()
	default:
	}
	if l.closing {
		return nil, ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	indexes, err := l.commitWriteGroup([]walWriteRequest{request})
	if err == nil {
		l.recordCommittedGroup([]walWriteRequest{request})
		request.future.complete(firstIndexes(indexes), nil)
	} else {
		request.future.complete(nil, err)
		go l.fail(err)
	}
	return request.future, nil
}

// Close stops new submissions, drains all accepted batches, syncs them, and
// releases the WAL file lock.
func (l *Log) Close() error {
	if l.opt.WriteMode == WriteModeInline {
		l.submitMu.Lock()
		l.closing = true
		l.submitMu.Unlock()
		l.finish(nil)
		l.closeDone()
		l.mu.Lock()
		err := l.closeErr
		l.mu.Unlock()
		return err
	}

	queueClose := false
	l.submitMu.Lock()
	if !l.closing {
		l.closing = true
		queueClose = true
	}
	l.submitMu.Unlock()

	if queueClose {
		_ = l.enqueue(context.Background(), walWriteRequest{close: true})
	}
	<-l.done

	l.mu.Lock()
	err := l.closeErr
	l.mu.Unlock()
	return err
}

// Stats returns the number of durable writer batches and records.
func (l *Log) Stats() (batches, records uint64) {
	return atomic.LoadUint64(&l.batches), atomic.LoadUint64(&l.records)
}

// DetailedStats returns writer, sync, queue, and backpressure telemetry.
func (l *Log) DetailedStats() DetailedStats {
	return DetailedStats{
		Batches:                atomic.LoadUint64(&l.batches),
		Records:                atomic.LoadUint64(&l.records),
		Requests:               atomic.LoadUint64(&l.requestsTotal),
		CoalescedRequests:      atomic.LoadUint64(&l.coalescedRequests),
		PayloadBytes:           atomic.LoadUint64(&l.payloadBytes),
		PhysicalWriteBytes:     atomic.LoadUint64(&l.physicalWriteBytes),
		WriteCalls:             atomic.LoadUint64(&l.writeCalls),
		WriteDurationNS:        atomic.LoadUint64(&l.writeDurationNS),
		WriteMaxNS:             atomic.LoadUint64(&l.writeMaxNS),
		SyncCalls:              atomic.LoadUint64(&l.syncCalls),
		SyncDurationNS:         atomic.LoadUint64(&l.syncDurationNS),
		SyncMaxNS:              atomic.LoadUint64(&l.syncMaxNS),
		SlowSync1ms:            atomic.LoadUint64(&l.slowSync1ms),
		SlowSync10ms:           atomic.LoadUint64(&l.slowSync10ms),
		QueueDepth:             l.requests.Len(),
		MaxQueueDepth:          atomic.LoadUint64(&l.maxQueueDepth),
		ProducerWaitCount:      atomic.LoadUint64(&l.producerWaitCount),
		ProducerWaitDurationNS: atomic.LoadUint64(&l.producerWaitDurationNS),
	}
}

func (l *Log) enqueue(ctx context.Context, request walWriteRequest) error {
	var waitStarted time.Time
	finishWait := func() {
		if waitStarted.IsZero() {
			return
		}
		atomic.AddUint64(&l.producerWaitDurationNS, uint64(time.Since(waitStarted)))
		waitStarted = time.Time{}
	}
	for {
		if l.requests.TryEnqueue(request) {
			updateAtomicMax(&l.maxQueueDepth, l.requests.Len())
			finishWait()
			return nil
		}
		if waitStarted.IsZero() {
			waitStarted = time.Now()
			atomic.AddUint64(&l.producerWaitCount, 1)
		}
		select {
		case <-ctx.Done():
			finishWait()
			return ctx.Err()
		case <-l.spaceAvailable:
		case <-l.failed:
			finishWait()
			return l.failedError()
		case <-l.done:
			finishWait()
			return ErrClosed
		}
	}
}

func (l *Log) failedError() error {
	l.mu.Lock()
	err := l.writeErr
	l.mu.Unlock()
	if err != nil {
		return err
	}
	return ErrClosed
}

func (l *Log) signalSpace() {
	select {
	case l.spaceAvailable <- struct{}{}:
	default:
	}
}

func (l *Log) run() {
	defer l.closeDone()

	var carry *walWriteRequest
	for {
		group, closeAfter, err := l.nextWriteGroup(&carry)
		if err != nil {
			l.fail(err)
			return
		}
		if len(group) > 0 {
			indexes, err := l.commitWriteGroup(group)
			if err != nil {
				for i := range group {
					group[i].future.complete(nil, err)
				}
				l.fail(err)
				return
			}
			l.recordCommittedGroup(group)
			for i := range group {
				var batchIndexes []uint64
				if indexes != nil {
					batchIndexes = indexes[i]
				}
				group[i].future.complete(batchIndexes, nil)
			}
		}
		if closeAfter {
			l.shutdown()
			return
		}
	}
}

func (l *Log) nextWriteGroup(carry **walWriteRequest) ([]walWriteRequest, bool, error) {
	var first walWriteRequest
	if *carry != nil {
		first = **carry
		*carry = nil
	} else {
		var err error
		first, err = l.nextRequest()
		if err != nil {
			return nil, false, err
		}
	}
	if first.close {
		return nil, true, nil
	}

	group := []walWriteRequest{first}
	records := first.records
	bytes := first.bytes
	for records < l.opt.MaxBatchRecords && bytes < l.opt.MaxBatchBytes {
		next, ok := l.tryNextRequest()
		if !ok {
			return group, false, nil
		}
		if next.close {
			return group, true, nil
		}
		if records+next.records > l.opt.MaxBatchRecords ||
			bytes+next.bytes > l.opt.MaxBatchBytes {
			*carry = &next
			return group, false, nil
		}
		group = append(group, next)
		records += next.records
		bytes += next.bytes
	}
	return group, false, nil
}

func (l *Log) nextRequest() (walWriteRequest, error) {
	for {
		request, status := l.requests.TryDequeue()
		switch status {
		case mpsc.DequeueReady:
			l.signalSpace()
			return request, nil
		case mpsc.DequeuePending:
			runtime.Gosched()
		case mpsc.DequeueEmpty:
			l.requests.Wait(nil)
		}
	}
}

func (l *Log) tryNextRequest() (walWriteRequest, bool) {
	for {
		request, status := l.requests.TryDequeue()
		switch status {
		case mpsc.DequeueReady:
			l.signalSpace()
			return request, true
		case mpsc.DequeuePending:
			runtime.Gosched()
		case mpsc.DequeueEmpty:
			return walWriteRequest{}, false
		}
	}
}

func (l *Log) commitWriteGroup(group []walWriteRequest) ([][]uint64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.closed {
		return nil, ErrClosed
	}
	if l.writeErr != nil {
		return nil, l.writeErr
	}

	totalRecords := recordCount(group)
	if uint64(totalRecords) > ^uint64(0)-l.nextIndex {
		return nil, ErrIndexExhausted
	}

	var indexes [][]uint64
	for i := range group {
		if group[i].skipIndexes {
			continue
		}
		if indexes == nil {
			indexes = make([][]uint64, len(group))
		}
		indexes[i] = make([]uint64, group[i].records)
	}
	newCheckpoints := make([]checkpoint, 0, totalRecords/checkpointInterval+1)
	l.writeBuf = l.writeBuf[:0]
	recordOffset := 0
	timestamp := l.opt.Now().UnixNano()
	for i := range group {
		for j, payload := range group[i].payloads {
			index := l.nextIndex + uint64(recordOffset)
			if indexes != nil && indexes[i] != nil {
				indexes[i][j] = index
			}
			recordOffset++

			frameSize := int64(recordHeaderSize) + int64(len(payload))
			bufferedSize := l.currentSize + int64(len(l.writeBuf))
			if l.current == nil || (bufferedSize > 0 && bufferedSize+frameSize > l.opt.MaxSegmentBytes) {
				if err := l.flushWriteBuffer(); err != nil {
					l.writeErr = err
					return nil, err
				}
				if err := l.rotate(index); err != nil {
					l.writeErr = err
					return nil, err
				}
			}
			if l.currentRecords%checkpointInterval == 0 {
				newCheckpoints = append(newCheckpoints, checkpoint{
					index:  index,
					path:   l.currentPath,
					offset: l.currentSize + int64(len(l.writeBuf)),
				})
			}
			var err error
			l.writeBuf, err = appendRecord(l.writeBuf, index, timestamp, payload)
			if err != nil {
				l.writeErr = err
				return nil, err
			}
			l.currentRecords++
		}
	}
	if err := l.flushWriteBuffer(); err != nil {
		l.writeErr = err
		return nil, err
	}
	if err := l.syncCurrent(); err != nil {
		l.writeErr = fmt.Errorf("wal: sync: %w", err)
		return nil, l.writeErr
	}
	l.checkpoints = append(l.checkpoints, newCheckpoints...)
	l.nextIndex += uint64(totalRecords)
	l.durableIndex.Store(l.nextIndex - 1)
	return indexes, nil
}

func recordCount(group []walWriteRequest) int {
	total := 0
	for i := range group {
		total += group[i].records
	}
	return total
}

func firstIndexes(indexes [][]uint64) []uint64 {
	if len(indexes) == 0 {
		return nil
	}
	return indexes[0]
}

func (l *Log) fail(err error) {
	l.failOnce.Do(func() {
		close(l.failed)
	})

	l.submitMu.Lock()
	l.closing = true
	l.submitMu.Unlock()

	l.mu.Lock()
	if l.writeErr == nil {
		l.writeErr = err
	}
	writeErr := l.writeErr
	l.mu.Unlock()

	for {
		request, status := l.requests.TryDequeue()
		switch status {
		case mpsc.DequeueReady:
			l.signalSpace()
			if !request.close && request.future != nil {
				request.future.complete(nil, writeErr)
			}
		case mpsc.DequeuePending:
			runtime.Gosched()
		case mpsc.DequeueEmpty:
			l.finish(writeErr)
			if l.opt.WriteMode == WriteModeInline {
				l.closeDone()
			}
			return
		}
	}
}

func (l *Log) closeDone() {
	l.doneOnce.Do(func() {
		close(l.done)
	})
}

func (l *Log) shutdown() {
	l.finish(nil)
}

func (l *Log) finish(runErr error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return
	}
	l.closed = true

	result := runErr
	if result == nil && l.writeErr != nil {
		result = l.writeErr
	}
	if result == nil && l.current != nil {
		if err := l.syncCurrent(); err != nil {
			result = fmt.Errorf("wal: final sync: %w", err)
			l.writeErr = result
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
	l.closeErr = result
}
