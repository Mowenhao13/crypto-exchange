package wal

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultGroupBatchSize = 128
	defaultGroupDelay     = 2 * time.Millisecond
)

type GroupOptions struct {
	MaxBatch int
	MaxDelay time.Duration
}

type appendRequest struct {
	ctx      context.Context
	payload  []byte
	response chan appendResult
}

type appendResult struct {
	index uint64
	err   error
}

type writeRequest struct {
	close  bool
	append appendRequest
}

// GroupWriter serializes append requests and commits them in batches. Callers
// block until their batch is written and synced.
type GroupWriter struct {
	log *Log
	opt GroupOptions

	stateMu  sync.RWMutex
	closed   bool
	closeErr error

	requests chan writeRequest
	done     chan struct{}

	batches uint64
	records uint64
}

func NewGroupWriter(log *Log, options GroupOptions) (*GroupWriter, error) {
	if log == nil {
		return nil, fmt.Errorf("wal: log must not be nil")
	}
	if options.MaxBatch <= 0 {
		options.MaxBatch = defaultGroupBatchSize
	}
	if options.MaxDelay <= 0 {
		options.MaxDelay = defaultGroupDelay
	}

	writer := &GroupWriter{
		log:      log,
		opt:      options,
		requests: make(chan writeRequest, options.MaxBatch*2),
		done:     make(chan struct{}),
	}
	go writer.run()
	return writer, nil
}

func (w *GroupWriter) Append(ctx context.Context, payload []byte) (uint64, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	response := make(chan appendResult, 1)
	request := appendRequest{
		ctx:      ctx,
		payload:  append([]byte(nil), payload...),
		response: response,
	}

	w.stateMu.RLock()
	if w.closed {
		w.stateMu.RUnlock()
		return 0, ErrClosed
	}
	select {
	case w.requests <- writeRequest{append: request}:
		w.stateMu.RUnlock()
	case <-ctx.Done():
		w.stateMu.RUnlock()
		return 0, ctx.Err()
	case <-w.done:
		w.stateMu.RUnlock()
		return 0, ErrClosed
	}

	result := <-response
	return result.index, result.err
}

func (w *GroupWriter) Close() error {
	w.stateMu.Lock()
	if !w.closed {
		w.closed = true
		w.requests <- writeRequest{close: true}
	}
	w.stateMu.Unlock()
	<-w.done
	return w.closeErr
}

func (w *GroupWriter) Stats() (batches, records uint64) {
	return atomic.LoadUint64(&w.batches), atomic.LoadUint64(&w.records)
}

func (w *GroupWriter) run() {
	defer close(w.done)

	for {
		first := <-w.requests
		if first.close {
			return
		}
		batch := []appendRequest{first.append}
		closeAfterBatch := w.collect(&batch)
		w.commit(batch)
		if closeAfterBatch {
			return
		}
	}
}

func (w *GroupWriter) collect(batch *[]appendRequest) bool {
	timer := time.NewTimer(w.opt.MaxDelay)
	defer timer.Stop()

	for len(*batch) < w.opt.MaxBatch {
		select {
		case request := <-w.requests:
			if request.close {
				return true
			}
			*batch = append(*batch, request.append)
		case <-timer.C:
			return false
		}
	}
	return false
}

func (w *GroupWriter) commit(batch []appendRequest) {
	active := batch[:0]
	payloads := make([][]byte, 0, len(batch))
	for _, request := range batch {
		if err := request.ctx.Err(); err != nil {
			request.response <- appendResult{err: err}
			continue
		}
		active = append(active, request)
		payloads = append(payloads, request.payload)
	}
	if len(active) == 0 {
		return
	}

	var indexes []uint64
	future, err := w.log.AppendBatch(context.Background(), Batch{Payloads: payloads})
	if err == nil {
		indexes, err = future.Wait(context.Background())
		if err == nil {
			if len(indexes) != len(active) {
				err = errors.New("wal: group writer index count mismatch")
			}
		}
	}
	if err != nil {
		for _, request := range active {
			request.response <- appendResult{err: err}
		}
		return
	}
	atomic.AddUint64(&w.batches, 1)
	atomic.AddUint64(&w.records, uint64(len(active)))
	for i, request := range active {
		request.response <- appendResult{index: indexes[i]}
	}
}
