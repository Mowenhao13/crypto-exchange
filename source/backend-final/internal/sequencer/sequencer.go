package sequencer

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/command"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/ringbuffer/mpsc"
)

const (
	defaultMaxBatch         = 4_096
	defaultCollectBatch     = 4_096
	defaultMaxBatchBytes    = 128 << 10
	defaultMaxDelay         = time.Millisecond
	defaultCommitDelay      = time.Millisecond
	defaultQueueDepth       = 64
	defaultMaxInFlight      = 10_000
	minimumApplyQueueSize   = 1_024
	maxPooledSubmitRequests = 8_192
	defaultApplyShards      = 8
	accountFinalizeChunk    = 256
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
// MaxBatchBytes is the soft encoded-byte trigger for the same commit batch.
type Options struct {
	MaxBatch              int
	CollectBatch          int
	MaxBatchBytes         int64
	MaxDelay              time.Duration
	CommitDelay           time.Duration
	RequestQueueDepth     int
	QueueDepth            int
	MaxInFlight           int
	ApplyQueueDepth       int
	SequentialApply       bool
	ShardedApply          bool
	ApplyShards           int
	DedicatedMarkets      []string
	AccountBatch          bool
	SkipIdleMarketAdvance bool
	InitialIndexes        map[string]uint64
	Now                   func() time.Time // accepted-time source; tests may inject a clock
	TransactionApplier    TransactionApplier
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
	if o.MaxBatchBytes <= 0 {
		o.MaxBatchBytes = defaultMaxBatchBytes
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
	if o.ApplyShards <= 0 {
		o.ApplyShards = defaultApplyShards
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	return o
}

type batchCompletion struct {
	results   []BatchResult
	written   []bool
	remaining atomic.Int32
	done      chan struct{}
	deferred  atomic.Bool
	closeOnce sync.Once
}

func newBatchCompletion(results []BatchResult) *batchCompletion {
	completion := &batchCompletion{
		results: results,
		written: make([]bool, len(results)),
		done:    make(chan struct{}),
	}
	completion.remaining.Store(int32(len(results)))
	if len(results) == 0 {
		completion.close()
	}
	return completion
}

func (c *batchCompletion) finish(position int, result Result, err error) {
	c.results[position] = BatchResult{Result: result, Err: err}
	c.written[position] = true
	if !c.deferred.Load() && c.remaining.Add(-1) == 0 {
		c.close()
	}
}

func (c *batchCompletion) deferCompletion() {
	c.deferred.Store(true)
}

// completeDeferred is called by the ordered sharded apply coordinator after it
// has written every result for the committed batch. It avoids one contended
// atomic decrement per command in the hot path.
func (c *batchCompletion) completeDeferred(fallback error) {
	for i := range c.results {
		if !c.written[i] {
			c.results[i] = BatchResult{Err: fallback}
			c.written[i] = true
		}
	}
	c.close()
}

func (c *batchCompletion) close() {
	c.closeOnce.Do(func() {
		close(c.done)
	})
}

type submitRequest struct {
	ctx         context.Context
	command     command.Command
	transaction command.Transaction
	completion  *batchCompletion
	position    int
	inFlight    *int64
}

func (r *submitRequest) finish(result Result, err error) {
	if r.completion != nil {
		r.completion.finish(r.position, result, err)
		if !r.completion.deferred.Load() && r.inFlight != nil {
			atomic.AddInt64(r.inFlight, -1)
		}
		return
	}
	if r.inFlight != nil {
		atomic.AddInt64(r.inFlight, -1)
	}
}

type sequenceRequest struct {
	submits []submitRequest
}

type committedBatch struct {
	batch    []submitRequest
	indexes  []uint64
	maxIndex uint64
}

// BatchResult is the terminal result for one command submitted through
// SubmitBatch. Commands are accepted and sequenced in slice order.
type BatchResult struct {
	Result Result
	Err    error
}

type shardedCommandState struct {
	prepared   bool
	done       atomic.Bool
	completion applyMatchCompletion
}

// TransactionApplier participates in the deterministic market state machine.
// Prepare runs after the command WAL is durable and before orderbook mutation.
// Finalize derives settlement/release effects from the matching result.
type TransactionApplier interface {
	Prepare(context.Context, uint64, command.Transaction) error
	Finalize(context.Context, uint64, command.Transaction, []engine.TradeEvent, error) error
}

// StagedTransactionApplier separates account preparation from ordered
// finalization. PrepareStage runs in WAL order before market matching;
// FinalizeStage runs in WAL order after the per-market match result arrives.
type StagedTransactionApplier interface {
	PrepareStage(context.Context, uint64, command.Transaction) error
	FinalizeStage(
		context.Context,
		uint64,
		command.Transaction,
		[]engine.TradeEvent,
		error,
		bool,
		bool,
	) error
	RejectStage(context.Context, uint64, command.Transaction, error) error
	AbortStage(uint64)
}

type StagedMatchResult struct {
	Trades          []engine.TradeEvent
	Err             error
	OrderOpen       bool
	OrderStateKnown bool
}

// StagedBatchTransactionApplier is an optional fast path for the sharded
// executor. It batches account Prepare/Finalize work for a whole committed
// batch while preserving command order.
type StagedBatchTransactionApplier interface {
	StagedTransactionApplier
	PrepareStages(context.Context, []uint64, []command.Transaction) []error
	FinalizeStages(context.Context, []uint64, []command.Transaction, []StagedMatchResult) []error
}

type transactionDomainError struct {
	err error
}

func (e transactionDomainError) Error() string {
	return e.err.Error()
}

func (e transactionDomainError) Unwrap() error {
	return e.err
}

// MarkTransactionDomainError identifies a deterministic business rejection.
// Infrastructure failures must remain unmarked so the sequencer stops.
func MarkTransactionDomainError(err error) error {
	if err == nil || IsTransactionDomainError(err) {
		return err
	}
	return transactionDomainError{err: err}
}

func IsTransactionDomainError(err error) bool {
	var target transactionDomainError
	return errors.As(err, &target)
}

// Stats is an inexpensive runtime snapshot intended for admission control,
// benchmark diagnostics, and production metrics.
type Stats struct {
	InFlight              int64
	Accepted              uint64
	Sequenced             uint64
	RejectedOverload      uint64
	RejectedInFlight      uint64
	RejectedIngressFull   uint64
	WALBatches            uint64
	WALRecords            uint64
	MaxObservedBatch      uint64
	MaxObservedBatchBytes uint64
	IngressQueueSize      int
	OrderingQueueSize     int
	LastProgressUnix      int64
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

	requests  *mpsc.Queue[sequenceRequest]
	ordered   chan []submitRequest
	committed chan committedBatch
	failed    chan struct{}
	walDone   chan struct{}
	applyDone chan struct{}
	done      chan struct{}

	lastAcceptedTimestamp int64
	inFlight              int64
	ingressCommands       int64
	accepted              uint64
	sequenced             uint64
	rejectedOverload      uint64
	rejectedInFlight      uint64
	rejectedIngressFull   uint64
	walBatches            uint64
	walRecords            uint64
	dispatchedIndex       atomic.Uint64
	maxObservedBatch      uint64
	maxObservedBatchBytes uint64
	lastProgressUnix      int64

	failOnce sync.Once
	errMu    sync.Mutex
	runErr   error

	batchPool          sync.Pool
	requestPool        sync.Pool
	positionPool       sync.Pool
	shardedStatePool   sync.Pool
	stagedTransactions []command.Transaction
	stagedResults      []StagedMatchResult
	applyWorkers       []*marketApplyWorker
	dedicatedWorkers   map[string]int
	sharedWorkerStart  int
	applyWorkersDone   sync.WaitGroup
	encodeBuf          []byte
	payloads           [][]byte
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

	applyQueueSize := options.ApplyQueueDepth
	if applyQueueSize <= 0 {
		applyQueueSize = options.MaxBatch
		if applyQueueSize < minimumApplyQueueSize {
			applyQueueSize = minimumApplyQueueSize
		}
	}
	markets := make(map[string]*Market, len(books))
	if options.ShardedApply {
		if _, ok := options.TransactionApplier.(StagedTransactionApplier); !ok {
			return nil, errors.New("sequencer: sharded apply requires a staged transaction applier")
		}
	}
	inlineApply := options.SequentialApply || options.ShardedApply
	for name, book := range books {
		markets[name] = newMarket(
			name,
			book,
			options.InitialIndexes[name],
			applyQueueSize,
			inlineApply,
			options.TransactionApplier,
		)
	}
	sequencer := &Sequencer{
		journal:   journal,
		options:   options,
		markets:   markets,
		requests:  mpsc.New[sequenceRequest](uint64(options.RequestQueueDepth)),
		ordered:   make(chan []submitRequest, options.QueueDepth),
		committed: make(chan committedBatch, 4),
		failed:    make(chan struct{}),
		walDone:   make(chan struct{}),
		applyDone: make(chan struct{}),
		done:      make(chan struct{}),
	}
	sequencer.batchPool.New = func() any {
		return make([]submitRequest, 0, options.MaxBatch)
	}
	sequencer.requestPool.New = func() any {
		return make([]submitRequest, 0, 512)
	}
	sequencer.shardedStatePool.New = func() any {
		return make([]shardedCommandState, 0, options.MaxBatch)
	}
	if options.ShardedApply {
		workerQueueDepth := options.MaxBatch/options.ApplyShards + 64
		sequencer.applyWorkers = make([]*marketApplyWorker, options.ApplyShards)
		if len(options.DedicatedMarkets) > 0 && options.ApplyShards > 1 {
			sequencer.dedicatedWorkers = make(map[string]int, len(options.DedicatedMarkets))
			for _, market := range options.DedicatedMarkets {
				if market == "" {
					continue
				}
				if _, exists := sequencer.dedicatedWorkers[market]; exists {
					continue
				}
				if len(sequencer.dedicatedWorkers) >= options.ApplyShards-1 {
					break
				}
				sequencer.dedicatedWorkers[market] = len(sequencer.dedicatedWorkers)
			}
			sequencer.sharedWorkerStart = len(sequencer.dedicatedWorkers)
		}
		for i := range sequencer.applyWorkers {
			worker := newMarketApplyWorker(i, sequencer.markets, workerQueueDepth)
			sequencer.applyWorkers[i] = worker
			sequencer.applyWorkersDone.Add(1)
			go func() {
				defer sequencer.applyWorkersDone.Done()
				worker.run()
			}()
		}
	}
	for _, market := range sequencer.markets {
		market.onFatal = sequencer.fail
		market.start()
	}
	go sequencer.runWAL()
	go sequencer.runApplyCoordinator()
	go sequencer.run()
	return sequencer, nil
}

func (s *Sequencer) Submit(ctx context.Context, cmd command.Command) (Result, error) {
	results, err := s.SubmitBatch(ctx, []command.Command{cmd})
	if err != nil {
		return Result{}, err
	}
	return results[0].Result, results[0].Err
}

// SubmitBatch admits and sequences all commands as one ordered unit. The
// response order always matches commands. A top-level error means the complete
// batch was rejected before sequencing; per-command domain failures are
// returned in BatchResult.Err after durable sequencing.
func (s *Sequencer) SubmitBatch(
	ctx context.Context,
	commands []command.Command,
) ([]BatchResult, error) {
	transactions := make([]command.Transaction, len(commands))
	for i := range commands {
		transactions[i].Command = commands[i]
	}
	return s.SubmitTransactions(ctx, transactions)
}

// SubmitTransactions admits commands together with their authoritative account
// reservation effects. One WAL record is written per transaction.
func (s *Sequencer) SubmitTransactions(
	ctx context.Context,
	transactions []command.Transaction,
) ([]BatchResult, error) {
	results := make([]BatchResult, len(transactions))
	return s.submitTransactions(ctx, transactions, results)
}

// SubmitTransactionsInto reuses a caller-owned result slice. The slice must be
// exactly the same length as transactions and is returned after the ordered
// sequencer has filled it. It is intended for the bounded UDS batch loop.
func (s *Sequencer) SubmitTransactionsInto(
	ctx context.Context,
	transactions []command.Transaction,
	results []BatchResult,
) ([]BatchResult, error) {
	if len(results) != len(transactions) {
		return nil, fmt.Errorf(
			"sequencer: result buffer length %d does not match transactions %d",
			len(results),
			len(transactions),
		)
	}
	return s.submitTransactions(ctx, transactions, results)
}

func (s *Sequencer) submitTransactions(
	ctx context.Context,
	transactions []command.Transaction,
	results []BatchResult,
) ([]BatchResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if len(transactions) == 0 {
		return results[:0], nil
	}
	clear(results)
	for i := range transactions {
		tx := transactions[i]
		if command.IsAccountOnlyTransaction(tx) {
			if tx.Reservation != nil || s.options.TransactionApplier == nil {
				return nil, fmt.Errorf(
					"sequencer: batch command %d: account-only transaction is unavailable",
					i,
				)
			}
		} else {
			if len(tx.AccountEffects) > 0 {
				return nil, fmt.Errorf(
					"sequencer: batch command %d: account effects require an account-only transaction",
					i,
				)
			}
			if err := tx.Command.ValidateIngress(); err != nil {
				return nil, fmt.Errorf("sequencer: batch command %d: %w", i, err)
			}
			if _, ok := s.markets[tx.Command.Market]; !ok {
				return nil, fmt.Errorf(
					"sequencer: batch command %d: unknown market %q",
					i,
					tx.Command.Market,
				)
			}
		}
		if reservation := tx.Reservation; reservation != nil {
			if (reservation.ReservationID == "" && reservation.OrderID == 0) ||
				reservation.UserID <= 0 ||
				reservation.Currency == "" ||
				reservation.Amount <= 0 ||
				reservation.CreatedAt <= 0 {
				return nil, fmt.Errorf("sequencer: batch command %d: invalid reservation effect", i)
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !s.tryAcquireInFlightN(len(transactions)) {
		atomic.AddUint64(&s.rejectedOverload, uint64(len(transactions)))
		atomic.AddUint64(&s.rejectedInFlight, uint64(len(transactions)))
		return nil, fmt.Errorf("%w: in-flight limit reached", ErrOverloaded)
	}

	requests := s.acquireSubmitRequests(len(transactions))
	defer s.releaseSubmitRequests(requests)
	completion := newBatchCompletion(results)
	for i := range transactions {
		requests[i] = submitRequest{
			ctx:         ctx,
			command:     transactions[i].Command,
			transaction: transactions[i],
			completion:  completion,
			position:    i,
			inFlight:    &s.inFlight,
		}
	}
	s.stateMu.RLock()
	if s.closed {
		s.stateMu.RUnlock()
		s.releasePreAdmission(requests)
		return nil, ErrClosed
	}
	select {
	case <-s.failed:
		s.stateMu.RUnlock()
		s.releasePreAdmission(requests)
		return nil, ErrUnavailable
	case <-s.done:
		s.stateMu.RUnlock()
		s.releasePreAdmission(requests)
		if s.failure() != nil {
			return nil, ErrUnavailable
		}
		return nil, ErrClosed
	default:
	}
	ingressCount := int64(len(requests))
	atomic.AddInt64(&s.ingressCommands, ingressCount)
	if !s.requests.TryEnqueue(sequenceRequest{submits: requests}) {
		s.stateMu.RUnlock()
		atomic.AddInt64(&s.ingressCommands, -ingressCount)
		s.releasePreAdmission(requests)
		atomic.AddUint64(&s.rejectedOverload, uint64(len(requests)))
		atomic.AddUint64(&s.rejectedIngressFull, uint64(len(requests)))
		return nil, fmt.Errorf("%w: ingress queue full", ErrOverloaded)
	}
	s.stateMu.RUnlock()
	atomic.AddUint64(&s.accepted, uint64(len(requests)))

	<-completion.done
	return results, nil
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
		InFlight:              atomic.LoadInt64(&s.inFlight),
		Accepted:              atomic.LoadUint64(&s.accepted),
		Sequenced:             atomic.LoadUint64(&s.sequenced),
		RejectedOverload:      atomic.LoadUint64(&s.rejectedOverload),
		RejectedInFlight:      atomic.LoadUint64(&s.rejectedInFlight),
		RejectedIngressFull:   atomic.LoadUint64(&s.rejectedIngressFull),
		WALBatches:            atomic.LoadUint64(&s.walBatches),
		WALRecords:            atomic.LoadUint64(&s.walRecords),
		MaxObservedBatch:      atomic.LoadUint64(&s.maxObservedBatch),
		MaxObservedBatchBytes: atomic.LoadUint64(&s.maxObservedBatchBytes),
		IngressQueueSize:      int(atomic.LoadInt64(&s.ingressCommands)),
		OrderingQueueSize:     len(s.ordered),
		LastProgressUnix:      atomic.LoadInt64(&s.lastProgressUnix),
	}
}

// Barrier ensures every market has applied all commands dispatched through
// the latest completed sequencer/WAL commit. Snapshot coordinators use it to
// establish a safe lower bound before capturing many markets independently.
func (s *Sequencer) Barrier(ctx context.Context) (uint64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	target := s.dispatchedIndex.Load()
	if target == 0 {
		return 0, nil
	}
	for _, market := range s.markets {
		if err := market.advance(target); err != nil {
			return 0, err
		}
	}
	for _, market := range s.markets {
		for {
			last, err := market.LastIndex()
			if err != nil {
				return 0, err
			}
			if last >= target {
				break
			}
			select {
			case <-ctx.Done():
				return last, ctx.Err()
			case <-time.After(time.Millisecond):
			}
		}
	}
	return target, nil
}

func (s *Sequencer) Close() error {
	s.stateMu.Lock()
	if !s.closed {
		s.closed = true
		s.requests.Notify()
	}
	s.stateMu.Unlock()
	<-s.done
	return s.closeErr
}

func (s *Sequencer) run() {
	defer close(s.done)
	for {
		first, ok := s.nextRequest()
		if !ok {
			close(s.ordered)
			<-s.walDone
			return
		}
		atomic.AddInt64(&s.ingressCommands, -int64(len(first.submits)))

		batch := s.acquireBatch()
		for i := range first.submits {
			if s.sequence(&first.submits[i]) {
				batch = append(batch, first.submits[i])
			}
		}
		closeAfterBatch := s.collect(&batch)
		if len(batch) > 0 {
			if !s.sendOrdered(batch) {
				s.releaseBatch(batch)
				s.stopAndDrain()
				close(s.ordered)
				<-s.walDone
				return
			}
		} else {
			s.releaseBatch(batch)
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
		request, status := s.requests.TryDequeue()
		switch status {
		case mpsc.DequeueReady:
			atomic.AddInt64(&s.ingressCommands, -int64(len(request.submits)))
			for i := range request.submits {
				if s.sequence(&request.submits[i]) {
					*batch = append(*batch, request.submits[i])
				}
			}
			continue
		case mpsc.DequeueEmpty:
			if s.shouldStop() {
				return true
			}
		}
		if !s.requests.Wait(timer.C) {
			return false
		}
	}
	return false
}

func (s *Sequencer) nextRequest() (sequenceRequest, bool) {
	for {
		request, status := s.requests.TryDequeue()
		switch status {
		case mpsc.DequeueReady:
			return request, true
		case mpsc.DequeueEmpty:
			if s.shouldStop() {
				return sequenceRequest{}, false
			}
		}
		s.requests.Wait(nil)
	}
}

// sequence assigns the authoritative accepted time. Once this succeeds, the
// command is irrevocable and Submit waits for its terminal result.
func (s *Sequencer) sequence(request *submitRequest) bool {
	if err := request.ctx.Err(); err != nil {
		request.finish(Result{}, err)
		return false
	}
	if !command.IsAccountOnlyTransaction(request.transaction) {
		timestamp, err := s.nextAcceptedTimestamp()
		if err != nil {
			request.finish(Result{}, err)
			return false
		}
		request.command.Timestamp = timestamp
		request.transaction.Command = request.command
	}
	atomic.AddUint64(&s.sequenced, 1)
	atomic.StoreInt64(&s.lastProgressUnix, time.Now().Unix())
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
			s.releaseBatch(batch)
			continue
		}

		merged := s.coalesce(batch)
		committed, err := s.commitBatch(merged)
		if err != nil {
			s.fail(err)
			s.releaseBatch(merged)
			continue
		}
		select {
		case s.committed <- committed:
		case <-s.failed:
			err := s.failure()
			if err == nil {
				err = ErrUnavailable
			}
			finishBatch(merged, err)
			s.releaseBatch(merged)
		}
	}
	close(s.committed)
	<-s.applyDone
}

// runApplyCoordinator consumes committed WAL batches in order. It is the only
// goroutine that advances account state and market apply indexes, which lets
// the WAL writer encode and fsync the next batch concurrently.
func (s *Sequencer) runApplyCoordinator() {
	defer close(s.applyDone)
	for committed := range s.committed {
		if err := s.failure(); err != nil {
			finishBatch(committed.batch, err)
			s.releaseBatch(committed.batch)
			continue
		}
		err := s.applyCommitted(committed)
		if err != nil {
			s.fail(err)
		}
		s.releaseBatch(committed.batch)
	}
}

func (s *Sequencer) applyCommitted(committed committedBatch) error {
	batch := committed.batch
	indexes := committed.indexes
	maxIndex := committed.maxIndex
	if s.options.ShardedApply {
		return s.applySharded(batch, indexes, maxIndex)
	}
	if s.options.SequentialApply {
		return s.applySequential(batch, indexes, maxIndex)
	}
	for i := range batch {
		request := &batch[i]
		if command.IsAccountOnlyTransaction(request.transaction) {
			err := s.applyAccountOnly(indexes[i], request.transaction)
			if err != nil {
				request.finish(Result{Index: indexes[i]}, err)
				if !IsTransactionDomainError(err) {
					finishBatch(batch[i+1:], err)
					return err
				}
			} else {
				request.finish(Result{Index: indexes[i]}, nil)
			}
			continue
		}
		market := s.markets[request.command.Market]
		if err := market.begin(indexes[i], request.transaction, *request); err != nil {
			request.finish(Result{Index: indexes[i]}, err)
		}
	}
	if !s.options.SkipIdleMarketAdvance {
		for _, market := range s.markets {
			if err := market.advance(maxIndex); err != nil {
				return err
			}
		}
	}
	s.dispatchedIndex.Store(maxIndex)
	return nil
}

func (s *Sequencer) coalesce(first []submitRequest) []submitRequest {
	merged := first
	batchBytes := encodedBatchSize(merged)
	if len(merged) >= s.options.MaxBatch || batchBytes >= s.options.MaxBatchBytes {
		return merged
	}
	timer := time.NewTimer(s.options.CommitDelay)
	defer timer.Stop()
	for len(merged) < s.options.MaxBatch {
		if batchBytes >= s.options.MaxBatchBytes {
			return merged
		}
		select {
		case next, ok := <-s.ordered:
			if !ok {
				return merged
			}
			batchBytes += encodedBatchSize(next)
			merged = append(merged, next...)
			s.releaseBatch(next)
		case <-timer.C:
			return merged
		}
	}
	return merged
}

func (s *Sequencer) commitBatch(batch []submitRequest) (committedBatch, error) {
	s.encodeBuf = s.encodeBuf[:0]
	s.payloads = s.payloads[:0]
	defer func() {
		s.payloads = s.payloads[:0]
	}()
	for i := range batch {
		start := len(s.encodeBuf)
		var err error
		s.encodeBuf, err = command.AppendTransactionEncode(s.encodeBuf, batch[i].transaction)
		if err != nil {
			finishBatch(batch, err)
			return committedBatch{}, err
		}
		s.payloads = append(s.payloads, s.encodeBuf[start:])
	}

	future, err := s.journal.AppendEncodedBatch(context.Background(), s.payloads)
	if err != nil {
		finishBatch(batch, err)
		return committedBatch{}, err
	}
	indexes, err := future.Wait(context.Background())
	if err != nil {
		finishBatch(batch, err)
		return committedBatch{}, err
	}
	if len(indexes) != len(batch) {
		err := errors.New("sequencer: WAL index count mismatch")
		finishBatch(batch, err)
		return committedBatch{}, err
	}

	atomic.AddUint64(&s.walBatches, 1)
	atomic.AddUint64(&s.walRecords, uint64(len(batch)))
	updateMaxUint64(&s.maxObservedBatch, uint64(len(batch)))
	updateMaxUint64(&s.maxObservedBatchBytes, uint64(len(s.encodeBuf)))

	maxIndex := indexes[len(indexes)-1]
	return committedBatch{
		batch:    batch,
		indexes:  indexes,
		maxIndex: maxIndex,
	}, nil
}

// applySharded keeps account preparation and finalization in WAL order while
// dispatching one batched match job per market worker. Worker writes go to
// disjoint state positions; one WaitGroup wait replaces per-command channels.
func (s *Sequencer) applySharded(
	batch []submitRequest,
	indexes []uint64,
	maxIndex uint64,
) (err error) {
	// The sharded coordinator writes every result for this committed batch
	// itself. Suppress the per-command completion atomic and close each owning
	// batch completion once, after the coordinator has produced all results.
	s.deferShardedCompletion(batch)
	defer func() {
		s.completeShardedCompletion(batch, err)
	}()
	staged, ok := s.options.TransactionApplier.(StagedTransactionApplier)
	if !ok {
		return errors.New("sequencer: sharded apply requires a staged transaction applier")
	}
	if s.options.AccountBatch {
		if batchApplier, ok := staged.(StagedBatchTransactionApplier); ok {
			return s.applyShardedBatch(batchApplier, batch, indexes, maxIndex)
		}
	}
	states := s.acquireShardedStates(len(batch))
	defer s.releaseShardedStates(states)
	doneCh := make(chan struct{}, len(s.applyWorkers))
	abortRemaining := func(from int) {
		for i := from; i < len(batch); i++ {
			if states[i].prepared {
				staged.AbortStage(indexes[i])
			}
		}
	}
	// Prepare reservations in global order. Successful reservations may be
	// prepared ahead of matching because finalization only releases/credits
	// balances for the current command.
	preparedCount := len(batch)
	for i := range batch {
		err := staged.PrepareStage(context.Background(), indexes[i], batch[i].transaction)
		if err != nil {
			if IsTransactionDomainError(err) {
				preparedCount = i
				break
			}
			staged.AbortStage(indexes[i])
			abortRemaining(0)
			batch[i].finish(Result{Index: indexes[i]}, err)
			finishBatch(batch[i+1:], err)
			return err
		}
		states[i].prepared = true
		if command.IsAccountOnlyTransaction(batch[i].transaction) {
			states[i].done.Store(true)
		}
	}
	positionsByWorker := s.buildWorkerPositions(batch, preparedCount)
	defer s.releaseWorkerPositions(positionsByWorker)
	for workerID, positions := range positionsByWorker {
		if len(positions) == 0 {
			continue
		}
		s.applyWorkers[workerID].tasks <- applyMatchBatch{
			positions: positions,
			requests:  batch,
			indexes:   indexes,
			states:    states,
			done:      doneCh,
		}
	}
	for i := range batch {
		request := &batch[i]
		if !states[i].prepared {
			err := staged.PrepareStage(context.Background(), indexes[i], request.transaction)
			if err != nil {
				if !IsTransactionDomainError(err) {
					staged.AbortStage(indexes[i])
					abortRemaining(i + 1)
					request.finish(Result{Index: indexes[i]}, err)
					finishBatch(batch[i+1:], err)
					return err
				}
				if rejectErr := staged.RejectStage(
					context.Background(),
					indexes[i],
					request.transaction,
					err,
				); rejectErr != nil {
					abortRemaining(i + 1)
					request.finish(Result{Index: indexes[i]}, rejectErr)
					finishBatch(batch[i+1:], rejectErr)
					return rejectErr
				}
				request.finish(Result{Index: indexes[i]}, err)
				continue
			}
			states[i].prepared = true
			if !command.IsAccountOnlyTransaction(request.transaction) {
				market := s.markets[request.transaction.Command.Market]
				outcome, matchErr := market.executeMatch(&applyRequest{
					index:       indexes[i],
					transaction: request.transaction,
					request:     *request,
				})
				states[i].completion = applyMatchCompletion{
					position:        i,
					trades:          outcome.trades,
					orderOpen:       outcome.orderOpen,
					orderStateKnown: outcome.orderStateKnown,
					err:             matchErr,
				}
			}
			states[i].done.Store(true)
		}
		for !states[i].done.Load() {
			<-doneCh
		}
		completion := states[i].completion
		if err := staged.FinalizeStage(
			context.Background(),
			indexes[i],
			request.transaction,
			completion.trades,
			completion.err,
			completion.orderOpen,
			completion.orderStateKnown,
		); err != nil {
			staged.AbortStage(indexes[i])
			abortRemaining(i + 1)
			request.finish(Result{Index: indexes[i], Trades: completion.trades}, err)
			finishBatch(batch[i+1:], err)
			return err
		}
		request.finish(Result{Index: indexes[i], Trades: completion.trades}, completion.err)
	}
	if !s.options.SkipIdleMarketAdvance {
		for _, market := range s.markets {
			if err := market.advance(maxIndex); err != nil {
				return err
			}
		}
	}
	s.dispatchedIndex.Store(maxIndex)
	return nil
}

func (s *Sequencer) deferShardedCompletion(batch []submitRequest) {
	for i := range batch {
		if completion := batch[i].completion; completion != nil {
			completion.deferCompletion()
		}
	}
}

func (s *Sequencer) completeShardedCompletion(batch []submitRequest, fallback error) {
	var previous *batchCompletion
	for i := range batch {
		completion := batch[i].completion
		if completion == nil {
			// Requests without a completion release admission in finish.
			continue
		}
		if completion != previous {
			completion.completeDeferred(fallback)
			previous = completion
		}
		if batch[i].inFlight != nil {
			atomic.AddInt64(batch[i].inFlight, -1)
		}
	}
}

func (s *Sequencer) buildWorkerPositions(batch []submitRequest, limit int) [][]int {
	if limit > len(batch) {
		limit = len(batch)
	}
	positionsByWorker := make([][]int, len(s.applyWorkers))
	counts := make([]int, len(s.applyWorkers))
	for i := 0; i < limit; i++ {
		if command.IsAccountOnlyTransaction(batch[i].transaction) {
			continue
		}
		workerID := s.workerForMarket(batch[i].transaction.Command.Market)
		counts[workerID]++
	}
	for workerID, count := range counts {
		if count == 0 {
			continue
		}
		positionsByWorker[workerID] = s.acquireWorkerPositions(count)
	}
	for i := 0; i < limit; i++ {
		if command.IsAccountOnlyTransaction(batch[i].transaction) {
			continue
		}
		workerID := s.workerForMarket(batch[i].transaction.Command.Market)
		positionsByWorker[workerID] = append(positionsByWorker[workerID], i)
	}
	return positionsByWorker
}

func (s *Sequencer) workerForMarket(market string) int {
	if len(s.dedicatedWorkers) > 0 {
		if id, ok := s.dedicatedWorkers[market]; ok {
			return id
		}
		sharedCount := len(s.applyWorkers) - s.sharedWorkerStart
		if sharedCount > 0 {
			return s.sharedWorkerStart + marketApplyWorkerID(market, sharedCount)
		}
	}
	return marketApplyWorkerID(market, len(s.applyWorkers))
}

func (s *Sequencer) releaseWorkerPositions(positions [][]int) {
	for _, workerPositions := range positions {
		if cap(workerPositions) == 0 || cap(workerPositions) > maxPooledSubmitRequests {
			continue
		}
		s.positionPool.Put(workerPositions[:0])
	}
}

func (s *Sequencer) acquireWorkerPositions(size int) []int {
	if value := s.positionPool.Get(); value != nil {
		positions := value.([]int)
		if cap(positions) >= size {
			return positions[:0]
		}
	}
	return make([]int, 0, size)
}

func (s *Sequencer) applyShardedBatch(
	applier StagedBatchTransactionApplier,
	batch []submitRequest,
	indexes []uint64,
	maxIndex uint64,
) error {
	states := s.acquireShardedStates(len(batch))
	defer s.releaseShardedStates(states)
	txs := s.stagedTransactions
	if cap(txs) < len(batch) {
		txs = make([]command.Transaction, len(batch))
	} else {
		txs = txs[:len(batch)]
	}
	clear(txs)
	for i := range batch {
		txs[i] = batch[i].transaction
	}
	s.stagedTransactions = txs
	defer func() {
		clear(txs)
		s.stagedTransactions = txs[:0]
	}()
	prepareErrors := applier.PrepareStages(context.Background(), indexes, txs)
	preparedCount := 0
	for i, err := range prepareErrors {
		if err == nil {
			states[i].prepared = true
			preparedCount = i + 1
			if command.IsAccountOnlyTransaction(txs[i]) {
				states[i].done.Store(true)
			}
			continue
		}
		if IsTransactionDomainError(err) ||
			errors.Is(err, account.ErrMutationBatchStopped) {
			break
		}
		for j := 0; j < len(batch); j++ {
			applier.AbortStage(indexes[j])
		}
		batch[i].finish(Result{Index: indexes[i]}, err)
		finishBatch(batch[i+1:], err)
		return err
	}
	doneCh := make(chan struct{}, len(s.applyWorkers))
	positionsByWorker := s.buildWorkerPositions(batch, preparedCount)
	defer s.releaseWorkerPositions(positionsByWorker)
	for workerID, positions := range positionsByWorker {
		if len(positions) == 0 {
			continue
		}
		s.applyWorkers[workerID].tasks <- applyMatchBatch{
			positions: positions,
			requests:  batch,
			indexes:   indexes,
			states:    states,
			done:      doneCh,
		}
	}
	if preparedCount > 0 {
		defer func() {
			clear(s.stagedResults)
			s.stagedResults = s.stagedResults[:0]
		}()
		for start := 0; start < preparedCount; start += accountFinalizeChunk {
			end := min(start+accountFinalizeChunk, preparedCount)
			size := end - start
			results := s.stagedResults
			if cap(results) < size {
				results = make([]StagedMatchResult, size)
			} else {
				results = results[:size]
			}
			clear(results)
			s.stagedResults = results
			for i := start; i < end; i++ {
				for !states[i].done.Load() {
					<-doneCh
				}
				completion := states[i].completion
				results[i-start] = StagedMatchResult{
					Trades:          completion.trades,
					Err:             completion.err,
					OrderOpen:       completion.orderOpen,
					OrderStateKnown: completion.orderStateKnown,
				}
			}
			finalizeErrors := applier.FinalizeStages(
				context.Background(),
				indexes[start:end],
				txs[start:end],
				results,
			)
			for i, finalizeErr := range finalizeErrors {
				position := start + i
				if finalizeErr != nil {
					for j := position; j < len(batch); j++ {
						applier.AbortStage(indexes[j])
					}
					batch[position].finish(
						Result{Index: indexes[position], Trades: results[i].Trades},
						finalizeErr,
					)
					finishBatch(batch[position+1:], finalizeErr)
					return finalizeErr
				}
				batch[position].finish(
					Result{Index: indexes[position], Trades: results[i].Trades},
					results[i].Err,
				)
			}
		}
	}

	// A domain rejection stops speculative preparation. Resume in WAL order
	// with scalar stages; this path is rare and does not affect the hot path.
	for i := preparedCount; i < len(batch); i++ {
		err := applier.PrepareStage(context.Background(), indexes[i], txs[i])
		if err != nil {
			if !IsTransactionDomainError(err) {
				applier.AbortStage(indexes[i])
				batch[i].finish(Result{Index: indexes[i]}, err)
				finishBatch(batch[i+1:], err)
				return err
			}
			if rejectErr := applier.RejectStage(
				context.Background(),
				indexes[i],
				txs[i],
				err,
			); rejectErr != nil {
				batch[i].finish(Result{Index: indexes[i]}, rejectErr)
				finishBatch(batch[i+1:], rejectErr)
				return rejectErr
			}
			batch[i].finish(Result{Index: indexes[i]}, err)
			continue
		}
		var completion applyMatchCompletion
		if !command.IsAccountOnlyTransaction(txs[i]) {
			market := s.markets[txs[i].Command.Market]
			outcome, matchErr := market.executeMatch(&applyRequest{
				index:       indexes[i],
				transaction: txs[i],
				request:     batch[i],
			})
			completion = applyMatchCompletion{
				position:        i,
				trades:          outcome.trades,
				orderOpen:       outcome.orderOpen,
				orderStateKnown: outcome.orderStateKnown,
				err:             matchErr,
			}
		}
		if err := applier.FinalizeStage(
			context.Background(),
			indexes[i],
			txs[i],
			completion.trades,
			completion.err,
			completion.orderOpen,
			completion.orderStateKnown,
		); err != nil {
			applier.AbortStage(indexes[i])
			batch[i].finish(Result{Index: indexes[i], Trades: completion.trades}, err)
			finishBatch(batch[i+1:], err)
			return err
		}
		batch[i].finish(Result{Index: indexes[i], Trades: completion.trades}, completion.err)
	}
	if !s.options.SkipIdleMarketAdvance {
		for _, market := range s.markets {
			if err := market.advance(maxIndex); err != nil {
				return err
			}
		}
	}
	s.dispatchedIndex.Store(maxIndex)
	return nil
}

// applySequential runs the committed WAL batch through one fixed executor in
// global command-index order. This avoids waking one market goroutine per
// command and contending on the unified account transaction lock.
func (s *Sequencer) applySequential(
	batch []submitRequest,
	indexes []uint64,
	maxIndex uint64,
) error {
	for i := range batch {
		request := &batch[i]
		if command.IsAccountOnlyTransaction(request.transaction) {
			err := s.applyAccountOnly(indexes[i], request.transaction)
			if err != nil {
				request.finish(Result{Index: indexes[i]}, err)
				if !IsTransactionDomainError(err) {
					finishBatch(batch[i+1:], err)
					return err
				}
			} else {
				request.finish(Result{Index: indexes[i]}, nil)
			}
		} else {
			market := s.markets[request.command.Market]
			market.execute(&applyRequest{
				index:       indexes[i],
				transaction: request.transaction,
				request:     *request,
			})
			if err := s.failure(); err != nil {
				finishBatch(batch[i+1:], err)
				return err
			}
		}
	}
	if !s.options.SkipIdleMarketAdvance {
		for _, market := range s.markets {
			if err := market.advance(maxIndex); err != nil {
				return err
			}
		}
	}
	s.dispatchedIndex.Store(maxIndex)
	return nil
}

func (s *Sequencer) applyAccountOnly(
	index uint64,
	tx command.Transaction,
) error {
	if s.options.TransactionApplier == nil {
		return errors.New("sequencer: account-only transaction applier is unavailable")
	}
	if err := s.options.TransactionApplier.Prepare(context.Background(), index, tx); err != nil {
		return err
	}
	if err := s.options.TransactionApplier.Finalize(
		context.Background(),
		index,
		tx,
		nil,
		nil,
	); err != nil {
		return err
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
	for _, worker := range s.applyWorkers {
		close(worker.tasks)
	}
	s.applyWorkersDone.Wait()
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
	return s.tryAcquireInFlightN(1)
}

func (s *Sequencer) tryAcquireInFlightN(count int) bool {
	if count <= 0 {
		return true
	}
	for {
		current := atomic.LoadInt64(&s.inFlight)
		if current+int64(count) > int64(s.options.MaxInFlight) {
			return false
		}
		if atomic.CompareAndSwapInt64(&s.inFlight, current, current+int64(count)) {
			return true
		}
	}
}

func (s *Sequencer) releaseInFlight() {
	atomic.AddInt64(&s.inFlight, -1)
}

func (s *Sequencer) releasePreAdmission(requests []submitRequest) {
	for range requests {
		s.releaseInFlight()
	}
}

func (s *Sequencer) stopAndDrain() {
	s.stateMu.Lock()
	s.closed = true
	s.stateMu.Unlock()
	s.requests.Notify()

	err := s.failure()
	if err == nil {
		err = ErrUnavailable
	}
	for {
		request, status := s.requests.TryDequeue()
		switch status {
		case mpsc.DequeueReady:
			atomic.AddInt64(&s.ingressCommands, -int64(len(request.submits)))
			finishBatch(request.submits, err)
			continue
		case mpsc.DequeueEmpty:
			return
		}
		s.requests.Wait(nil)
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
		s.requests.Notify()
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

func (s *Sequencer) acquireBatch() []submitRequest {
	batch := s.batchPool.Get().([]submitRequest)
	return batch[:0]
}

func (s *Sequencer) acquireShardedStates(size int) []shardedCommandState {
	states := s.shardedStatePool.Get().([]shardedCommandState)
	if cap(states) < size {
		states = make([]shardedCommandState, size)
	} else {
		states = states[:size]
		clear(states)
	}
	return states
}

func (s *Sequencer) releaseShardedStates(states []shardedCommandState) {
	clear(states)
	s.shardedStatePool.Put(states[:0])
}

func (s *Sequencer) acquireSubmitRequests(size int) []submitRequest {
	if value := s.requestPool.Get(); value != nil {
		requests := value.([]submitRequest)
		if cap(requests) >= size {
			return requests[:size]
		}
	}
	return make([]submitRequest, size)
}

func (s *Sequencer) releaseSubmitRequests(requests []submitRequest) {
	for i := range requests {
		requests[i] = submitRequest{}
	}
	if cap(requests) <= maxPooledSubmitRequests {
		s.requestPool.Put(requests[:0])
	}
}

func (s *Sequencer) releaseBatch(batch []submitRequest) {
	for i := range batch {
		batch[i] = submitRequest{}
	}
	s.batchPool.Put(batch[:0])
}

func encodedBatchSize(batch []submitRequest) int64 {
	var size int
	for i := range batch {
		transactionSize, err := command.TransactionEncodedSize(batch[i].transaction)
		if err != nil {
			return int64(^uint64(0) >> 1)
		}
		size += transactionSize
	}
	return int64(size)
}

func (s *Sequencer) shouldStop() bool {
	s.stateMu.RLock()
	closed := s.closed
	s.stateMu.RUnlock()
	if closed {
		return true
	}
	select {
	case <-s.failed:
		return true
	default:
		return false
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
