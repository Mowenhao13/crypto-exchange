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

type submitRequest struct {
	ctx         context.Context
	command     command.Command
	transaction command.Transaction
	response    chan submitResponse
	inFlight    *int64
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
	submits []submitRequest
}

// BatchResult is the terminal result for one command submitted through
// SubmitBatch. Commands are accepted and sequenced in slice order.
type BatchResult struct {
	Result Result
	Err    error
}

type shardedCommandState struct {
	prepared   bool
	done       bool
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

	requests *mpsc.Queue[sequenceRequest]
	ordered  chan []submitRequest
	failed   chan struct{}
	walDone  chan struct{}
	done     chan struct{}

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

	batchPool         sync.Pool
	requestPool       sync.Pool
	responsePool      sync.Pool
	shardedStatePool  sync.Pool
	shardedResultPool sync.Pool
	applyWorkers      []*marketApplyWorker
	applyWorkersDone  sync.WaitGroup
	encodeBuf         []byte
	payloads          [][]byte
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
		journal:  journal,
		options:  options,
		markets:  markets,
		requests: mpsc.New[sequenceRequest](uint64(options.RequestQueueDepth)),
		ordered:  make(chan []submitRequest, options.QueueDepth),
		failed:   make(chan struct{}),
		walDone:  make(chan struct{}),
		done:     make(chan struct{}),
	}
	sequencer.batchPool.New = func() any {
		return make([]submitRequest, 0, options.MaxBatch)
	}
	sequencer.requestPool.New = func() any {
		return make([]submitRequest, 0, 512)
	}
	sequencer.responsePool.New = func() any {
		return make(chan submitResponse, 1)
	}
	sequencer.shardedStatePool.New = func() any {
		return make([]shardedCommandState, 0, options.MaxBatch)
	}
	sequencer.shardedResultPool.New = func() any {
		return make(chan applyMatchCompletion, options.MaxBatch)
	}
	if options.ShardedApply {
		workerQueueDepth := options.MaxBatch/options.ApplyShards + 64
		sequencer.applyWorkers = make([]*marketApplyWorker, options.ApplyShards)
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
			if reservation.ReservationID == "" ||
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
	for i := range transactions {
		requests[i] = submitRequest{
			ctx:         ctx,
			command:     transactions[i].Command,
			transaction: transactions[i],
			response:    s.acquireResponse(),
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

	for i := range requests {
		response := <-requests[i].response
		results[i] = BatchResult{Result: response.result, Err: response.err}
		s.releaseResponse(requests[i].response)
	}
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
		if err := s.commitBatch(merged); err != nil {
			s.fail(err)
		}
		s.releaseBatch(merged)
	}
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

func (s *Sequencer) commitBatch(batch []submitRequest) error {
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
			return err
		}
		s.payloads = append(s.payloads, s.encodeBuf[start:])
	}

	future, err := s.journal.AppendEncodedBatch(context.Background(), s.payloads)
	if err != nil {
		finishBatch(batch, err)
		return err
	}
	indexes, err := future.Wait(context.Background())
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
	updateMaxUint64(&s.maxObservedBatchBytes, uint64(len(s.encodeBuf)))

	maxIndex := indexes[len(indexes)-1]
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

// applySharded keeps account preparation and finalization in WAL order while
// dispatching independent market matches to a fixed worker pool. Market match
// results capture whether the command's own order remained open immediately
// after that command, so account finalization never has to inspect a book that
// may already have advanced to a later command.
func (s *Sequencer) applySharded(
	batch []submitRequest,
	indexes []uint64,
	maxIndex uint64,
) error {
	staged, ok := s.options.TransactionApplier.(StagedTransactionApplier)
	if !ok {
		return errors.New("sequencer: sharded apply requires a staged transaction applier")
	}
	states := s.acquireShardedStates(len(batch))
	defer s.releaseShardedStates(states)
	resultCh := s.acquireShardedResults(len(batch))
	resultsPooled := false
	defer func() {
		if resultsPooled {
			s.releaseShardedResults(resultCh)
		}
	}()
	dispatch := func(position int) error {
		request := &batch[position]
		if command.IsAccountOnlyTransaction(request.transaction) {
			states[position].done = true
			return nil
		}
		market := request.transaction.Command.Market
		workerID := marketApplyWorkerID(market, len(s.applyWorkers))
		s.applyWorkers[workerID].tasks <- applyMatchTask{
			position: position,
			index:    indexes[position],
			request:  *request,
			resultCh: resultCh,
		}
		return nil
	}
	abortRemaining := func(from int) {
		for i := from; i < len(batch); i++ {
			if states[i].prepared {
				staged.AbortStage(indexes[i])
			}
		}
	}

	// Prepare reservations in global order. Successful reservations may be
	// prepared ahead of matching because finalization only releases/credits
	// balances for the current command. If a reservation is temporarily
	// underfunded, stop speculative work and retry it at its finalization turn.
	for i := range batch {
		err := staged.PrepareStage(context.Background(), indexes[i], batch[i].transaction)
		if err != nil {
			if IsTransactionDomainError(err) {
				break
			}
			staged.AbortStage(indexes[i])
			abortRemaining(0)
			batch[i].finish(Result{Index: indexes[i]}, err)
			finishBatch(batch[i+1:], err)
			return err
		}
		states[i].prepared = true
		if err := dispatch(i); err != nil {
			abortRemaining(0)
			batch[i].finish(Result{Index: indexes[i]}, err)
			finishBatch(batch[i+1:], err)
			return err
		}
	}

	for i := range batch {
		request := &batch[i]
		if !states[i].prepared {
			// The speculative prepare pass stopped here. Process commands in
			// global order so temporary account rejections cannot be hidden by
			// a later command in the same batch.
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
			if err := dispatch(i); err != nil {
				abortRemaining(0)
				request.finish(Result{Index: indexes[i]}, err)
				finishBatch(batch[i+1:], err)
				return err
			}
		}

		for !states[i].done {
			completion := <-resultCh
			if completion.position < 0 || completion.position >= len(states) {
				err := errors.New("sequencer: invalid apply completion position")
				abortRemaining(i)
				finishBatch(batch[i:], err)
				return err
			}
			states[completion.position].completion = completion
			states[completion.position].done = true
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
	resultsPooled = true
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
	for i := range requests {
		s.releaseInFlight()
		s.releaseResponse(requests[i].response)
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

func (s *Sequencer) acquireShardedResults(size int) chan applyMatchCompletion {
	resultCh := s.shardedResultPool.Get().(chan applyMatchCompletion)
	if cap(resultCh) < size {
		resultCh = make(chan applyMatchCompletion, size)
	} else {
		for {
			select {
			case <-resultCh:
			default:
				return resultCh
			}
		}
	}
	return resultCh
}

func (s *Sequencer) releaseShardedResults(resultCh chan applyMatchCompletion) {
	for {
		select {
		case <-resultCh:
		default:
			s.shardedResultPool.Put(resultCh)
			return
		}
	}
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

func (s *Sequencer) acquireResponse() chan submitResponse {
	return s.responsePool.Get().(chan submitResponse)
}

func (s *Sequencer) releaseResponse(response chan submitResponse) {
	s.responsePool.Put(response)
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
