package sequencer

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/command"
)

const (
	defaultMaxBatch       = 4_096
	defaultCollectBatch   = 4_096
	defaultMaxDelay       = time.Millisecond
	defaultCommitDelay    = time.Millisecond
	defaultQueueDepth     = 64
	defaultMaxInFlight    = 10_000
	minimumApplyQueueSize = 1_024
)

var (
	ErrClosed             = errors.New("sequencer: closed")
	ErrUnavailable        = errors.New("sequencer: unavailable")
	ErrOverloaded         = errors.New("sequencer: overloaded")
	ErrInvalidTimestamp   = errors.New("sequencer: invalid accepted timestamp")
	ErrTimestampExhausted = errors.New("sequencer: accepted timestamp exhausted")
)

// Options controls ordering, WAL coalescing, and admission behavior.
//
// MaxBatch is the soft upper bound for one durable WAL append. CollectBatch is
// the much smaller in-memory collection batch. Splitting the two lets Stage 1
// keep ordering while Stage 2 coalesces several collection batches during I/O.
type Options struct {
	MaxBatch          int
	CollectBatch      int
	MaxDelay          time.Duration
	CommitDelay       time.Duration
	RequestQueueDepth int
	QueueDepth        int
	MaxInFlight       int
	InitialIndexes    map[string]uint64
	Now               func() time.Time // accepted-time source; tests may inject a clock
}

func (o Options) normalized() Options {
	if o.MaxBatch <= 0 {
		o.MaxBatch = defaultMaxBatch
	}
	if o.CollectBatch <= 0 {
		o.CollectBatch = defaultCollectBatch
	}
	if o.CollectBatch > o.MaxBatch {
		o.CollectBatch = o.MaxBatch
	}
	if o.MaxDelay <= 0 {
		o.MaxDelay = defaultMaxDelay
	}
	if o.CommitDelay <= 0 {
		o.CommitDelay = defaultCommitDelay
	}
	if o.RequestQueueDepth <= 0 {
		o.RequestQueueDepth = o.MaxBatch * 2
	}
	if o.QueueDepth <= 0 {
		o.QueueDepth = defaultQueueDepth
	}
	if o.MaxInFlight <= 0 {
		o.MaxInFlight = defaultMaxInFlight
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	return o
}

type submitRequest struct {
	ctx      context.Context
	command  command.Command
	response chan submitResponse
	inFlight *int64
}

func (r *submitRequest) finish(result Result, err error) {
	r.response <- submitResponse{result: result, err: err}
	atomic.AddInt64(r.inFlight, -1)
}

type submitResponse struct {
	result Result
	err    error
}

type sequenceRequest struct {
	close  bool
	submit submitRequest
}

// Stats is an inexpensive runtime snapshot intended for admission control,
// benchmark diagnostics, and production metrics.
type Stats struct {
	InFlight          int64
	Accepted          uint64
	Sequenced         uint64
	RejectedOverload  uint64
	WALBatches        uint64
	WALRecords        uint64
	MaxObservedBatch  uint64
	IngressQueueSize  int
	OrderingQueueSize int
}

// Sequencer is the single command collector. It preserves accepted ordering in
// memory, hands batches to one WAL flusher, and lets market workers complete
// requests directly after durable commit and matching.
type Sequencer struct {
	journal *command.Journal
	options Options
	markets map[string]*Market

	stateMu  sync.RWMutex
	closed   bool
	closeErr error

	requests chan sequenceRequest
	ordered  chan []submitRequest
	failed   chan struct{}
	walDone  chan struct{}
	done     chan struct{}

	lastAcceptedTimestamp int64
	inFlight              int64
	accepted              uint64
	sequenced             uint64
	rejectedOverload      uint64
	walBatches            uint64
	walRecords            uint64
	maxObservedBatch      uint64

	failOnce sync.Once
	errMu    sync.Mutex
	runErr   error
}

func New(journal *command.Journal, books map[string]*engine.Orderbook, options Options) (*Sequencer, error) {
	if journal == nil {
		return nil, fmt.Errorf("sequencer: journal must not be nil")
	}
	if len(books) == 0 {
		return nil, fmt.Errorf("sequencer: at least one market is required")
	}
	options = options.normalized()
	for name, book := range books {
		if name == "" || book == nil {
			return nil, fmt.Errorf("sequencer: invalid market %q", name)
		}
	}

	applyQueueSize := options.MaxBatch
	if applyQueueSize < minimumApplyQueueSize {
		applyQueueSize = minimumApplyQueueSize
	}
	markets := make(map[string]*Market, len(books))
	for name, book := range books {
		markets[name] = newMarket(name, book, options.InitialIndexes[name], applyQueueSize)
	}
	sequencer := &Sequencer{
		journal:  journal,
		options:  options,
		markets:  markets,
		requests: make(chan sequenceRequest, options.RequestQueueDepth),
		ordered:  make(chan []submitRequest, options.QueueDepth),
		failed:   make(chan struct{}),
		walDone:  make(chan struct{}),
		done:     make(chan struct{}),
	}
	go sequencer.runWAL()
	go sequencer.run()
	return sequencer, nil
}

func (s *Sequencer) Submit(ctx context.Context, cmd command.Command) (Result, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := cmd.ValidateIngress(); err != nil {
		return Result{}, err
	}
	if _, ok := s.markets[cmd.Market]; !ok {
		return Result{}, fmt.Errorf("sequencer: unknown market %q", cmd.Market)
	}
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	if !s.tryAcquireInFlight() {
		atomic.AddUint64(&s.rejectedOverload, 1)
		return Result{}, ErrOverloaded
	}

	request := submitRequest{
		ctx:      ctx,
		command:  cmd,
		response: make(chan submitResponse, 1),
		inFlight: &s.inFlight,
	}
	s.stateMu.RLock()
	if s.closed {
		s.stateMu.RUnlock()
		s.releaseInFlight()
		return Result{}, ErrClosed
	}
	select {
	case <-s.failed:
		s.stateMu.RUnlock()
		s.releaseInFlight()
		return Result{}, ErrUnavailable
	case <-s.done:
		s.stateMu.RUnlock()
		s.releaseInFlight()
		return Result{}, ErrClosed
	default:
	}
	select {
	case <-s.failed:
		s.stateMu.RUnlock()
		s.releaseInFlight()
		return Result{}, ErrUnavailable
	case s.requests <- sequenceRequest{submit: request}:
		s.stateMu.RUnlock()
	case <-s.done:
		s.stateMu.RUnlock()
		s.releaseInFlight()
		return Result{}, ErrClosed
	default:
		s.stateMu.RUnlock()
		s.releaseInFlight()
		atomic.AddUint64(&s.rejectedOverload, 1)
		return Result{}, ErrOverloaded
	}
	atomic.AddUint64(&s.accepted, 1)

	response := <-request.response
	return response.result, response.err
}

// Append accepts command-encoded bytes from the UDS collector.
func (s *Sequencer) Append(ctx context.Context, payload []byte) (uint64, error) {
	cmd, err := command.DecodeIngress(payload)
	if err != nil {
		return 0, err
	}
	result, err := s.Submit(ctx, cmd)
	return result.Index, err
}

func (s *Sequencer) Market(name string) (*Market, bool) {
	market, ok := s.markets[name]
	return market, ok
}

func (s *Sequencer) Stats() Stats {
	return Stats{
		InFlight:          atomic.LoadInt64(&s.inFlight),
		Accepted:          atomic.LoadUint64(&s.accepted),
		Sequenced:         atomic.LoadUint64(&s.sequenced),
		RejectedOverload:  atomic.LoadUint64(&s.rejectedOverload),
		WALBatches:        atomic.LoadUint64(&s.walBatches),
		WALRecords:        atomic.LoadUint64(&s.walRecords),
		MaxObservedBatch:  atomic.LoadUint64(&s.maxObservedBatch),
		IngressQueueSize:  len(s.requests),
		OrderingQueueSize: len(s.ordered),
	}
}

func (s *Sequencer) Close() error {
	s.stateMu.Lock()
	if !s.closed {
		s.closed = true
		s.requests <- sequenceRequest{close: true}
	}
	s.stateMu.Unlock()
	<-s.done
	return s.closeErr
}

func (s *Sequencer) run() {
	defer close(s.done)
	scratch := make([]submitRequest, 0, s.options.CollectBatch)

	for {
		first := <-s.requests
		if first.close {
			close(s.ordered)
			<-s.walDone
			return
		}

		scratch = scratch[:0]
		if s.sequence(&first.submit) {
			scratch = append(scratch, first.submit)
		}
		closeAfterBatch := s.collect(&scratch)
		if len(scratch) > 0 {
			batch := make([]submitRequest, len(scratch))
			copy(batch, scratch)
			if !s.sendOrdered(batch) {
				s.stopAndDrain()
				close(s.ordered)
				<-s.walDone
				return
			}
		}
		if closeAfterBatch {
			close(s.ordered)
			<-s.walDone
			return
		}
	}
}

func (s *Sequencer) collect(batch *[]submitRequest) bool {
	timer := time.NewTimer(s.options.MaxDelay)
	defer timer.Stop()

	for len(*batch) < s.options.CollectBatch {
		select {
		case request := <-s.requests:
			if request.close {
				return true
			}
			submit := request.submit
			if s.sequence(&submit) {
				*batch = append(*batch, submit)
			}
		case <-timer.C:
			return false
		}
	}
	return false
}

// sequence assigns the authoritative accepted time. Once this succeeds, the
// command is irrevocable and Submit waits for its terminal result.
func (s *Sequencer) sequence(request *submitRequest) bool {
	if err := request.ctx.Err(); err != nil {
		request.finish(Result{}, err)
		return false
	}
	timestamp, err := s.nextAcceptedTimestamp()
	if err != nil {
		request.finish(Result{}, err)
		return false
	}
	request.command.Timestamp = timestamp
	atomic.AddUint64(&s.sequenced, 1)
	return true
}

func (s *Sequencer) sendOrdered(batch []submitRequest) bool {
	select {
	case s.ordered <- batch:
		return true
	case <-s.failed:
		for i := range batch {
			batch[i].finish(Result{}, s.failure())
		}
		return false
	}
}

func (s *Sequencer) runWAL() {
	defer close(s.walDone)
	defer s.closeMarkets()

	for batch := range s.ordered {
		if err := s.failure(); err != nil {
			finishBatch(batch, err)
			continue
		}

		merged := s.coalesce(batch)
		if err := s.commitBatch(merged); err != nil {
			s.fail(err)
		}
	}
}

func (s *Sequencer) coalesce(first []submitRequest) []submitRequest {
	merged := first
	if len(merged) >= s.options.MaxBatch {
		return merged
	}
	timer := time.NewTimer(s.options.CommitDelay)
	defer timer.Stop()
	for len(merged) < s.options.MaxBatch {
		select {
		case next, ok := <-s.ordered:
			if !ok {
				return merged
			}
			merged = append(merged, next...)
		case <-timer.C:
			return merged
		}
	}
	return merged
}

func (s *Sequencer) commitBatch(batch []submitRequest) error {
	commands := make([]command.Command, 0, len(batch))
	for i := range batch {
		commands = append(commands, batch[i].command)
	}

	indexes, err := s.journal.AppendBatch(commands)
	if err != nil {
		finishBatch(batch, err)
		return err
	}
	if len(indexes) != len(batch) {
		err := errors.New("sequencer: WAL index count mismatch")
		finishBatch(batch, err)
		return err
	}

	atomic.AddUint64(&s.walBatches, 1)
	atomic.AddUint64(&s.walRecords, uint64(len(batch)))
	updateMaxUint64(&s.maxObservedBatch, uint64(len(batch)))

	maxIndex := indexes[len(indexes)-1]
	for i := range batch {
		request := &batch[i]
		market := s.markets[request.command.Market]
		if err := market.begin(indexes[i], request.command, request); err != nil {
			request.finish(Result{Index: indexes[i]}, err)
		}
	}
	for _, market := range s.markets {
		if err := market.advance(maxIndex); err != nil {
			return err
		}
	}
	return nil
}

func (s *Sequencer) nextAcceptedTimestamp() (int64, error) {
	timestamp := s.options.Now().UnixNano()
	if timestamp <= 0 {
		return 0, fmt.Errorf("%w: now=%d", ErrInvalidTimestamp, timestamp)
	}
	if timestamp <= s.lastAcceptedTimestamp {
		if s.lastAcceptedTimestamp == math.MaxInt64 {
			return 0, ErrTimestampExhausted
		}
		timestamp = s.lastAcceptedTimestamp + 1
	}
	s.lastAcceptedTimestamp = timestamp
	return timestamp, nil
}

func (s *Sequencer) closeMarkets() {
	var result error
	for _, market := range s.markets {
		if err := market.close(); err != nil && result == nil {
			result = err
		}
	}
	if err := s.journal.Close(); err != nil && result == nil {
		result = err
	}
	if result != nil {
		s.fail(result)
	}
	s.stateMu.Lock()
	s.closeErr = s.failure()
	s.stateMu.Unlock()
}

func (s *Sequencer) tryAcquireInFlight() bool {
	for {
		current := atomic.LoadInt64(&s.inFlight)
		if current >= int64(s.options.MaxInFlight) {
			return false
		}
		if atomic.CompareAndSwapInt64(&s.inFlight, current, current+1) {
			return true
		}
	}
}

func (s *Sequencer) releaseInFlight() {
	atomic.AddInt64(&s.inFlight, -1)
}

func (s *Sequencer) stopAndDrain() {
	s.stateMu.Lock()
	s.closed = true
	s.stateMu.Unlock()

	err := s.failure()
	if err == nil {
		err = ErrUnavailable
	}
	for {
		select {
		case request := <-s.requests:
			if request.close {
				continue
			}
			request.submit.finish(Result{}, err)
		default:
			return
		}
	}
}

func (s *Sequencer) fail(err error) {
	if err == nil {
		return
	}
	s.errMu.Lock()
	if s.runErr == nil {
		s.runErr = err
	}
	s.errMu.Unlock()
	s.failOnce.Do(func() {
		close(s.failed)
	})
}

func (s *Sequencer) failure() error {
	s.errMu.Lock()
	defer s.errMu.Unlock()
	return s.runErr
}

func finishBatch(batch []submitRequest, err error) {
	for i := range batch {
		batch[i].finish(Result{}, err)
	}
}

func updateMaxUint64(target *uint64, value uint64) {
	for {
		current := atomic.LoadUint64(target)
		if value <= current || atomic.CompareAndSwapUint64(target, current, value) {
			return
		}
	}
}
