package durable

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/wal"
)

const (
	defaultAccountQueueDepth             = 65_536
	defaultAccountMaxBatchSize           = 64
	defaultAccountMaxBatchDelay          = 250 * time.Microsecond
	defaultAccountSnapshotInterval       = 30 * time.Minute
	defaultAccountProjectionCursorEvery  = time.Second
	defaultAccountProjectionLag          = 1_024
	defaultAccountProjectionLowWatermark = 960
	defaultAccountProjectionDrain        = 30 * time.Second
	defaultAccountWALAppendTimeout       = 15 * time.Second
	defaultAccountProjectionBatchSize    = 32
	defaultAccountHistoryLimit           = 131_072
	defaultAccountBalanceProjectionEvery = 250 * time.Millisecond
)

var (
	ErrClosed               = errors.New("account durable: closed")
	ErrProjectionOverloaded = errors.New("account durable: projection overloaded")
)

type Config struct {
	Directory                 string
	Projection                account.Store
	QueueDepth                int
	MaxBatchSize              int
	MaxBatchDelay             time.Duration
	SnapshotInterval          time.Duration
	ProjectionCursorInterval  time.Duration
	ProjectionBatchSize       int
	MaxProjectionLag          uint64
	ProjectionLowWatermark    uint64
	HistoryLimit              int
	ProjectionDrainTimeout    time.Duration
	SnapshotProjectionTimeout time.Duration
	WALAppendTimeout          time.Duration
	RejectProjectionOverload  bool
	CompactBalanceProjection  bool
	BalanceProjectionInterval time.Duration
	WALOptions                wal.Options
}

type Store struct {
	config Config

	memory     *account.MemoryStore
	journal    *wal.Log
	follower   *wal.Follower
	projection account.Store

	walDir       string
	snapshotPath string
	cursorPath   string

	queue         chan *writerRequest
	stop          chan struct{}
	writerDone    chan struct{}
	projectorDone chan struct{}
	snapshotDone  chan struct{}
	ctx           context.Context
	cancel        context.CancelFunc

	stateMu sync.RWMutex
	closed  bool

	unifiedMu      sync.Mutex
	unifiedOrderMu sync.Mutex
	unifiedCond    *sync.Cond
	unifiedActive  bool
	unifiedIndex   atomic.Uint64

	cursorMu        sync.Mutex
	persistedCursor uint64
	truncateMu      sync.Mutex
	projectMu       sync.Mutex
	wakeMu          sync.Mutex
	wake            chan struct{}

	projectedIndex  atomic.Uint64
	snapshotIndex   atomic.Uint64
	snapshotCommand atomic.Uint64
	snapshotBarrier atomic.Uint64

	queuedTotal      atomic.Uint64
	rejectedTotal    atomic.Uint64
	batches          atomic.Uint64
	requests         atomic.Uint64
	failedBatches    atomic.Uint64
	domainErrors     atomic.Uint64
	maxBatch         atomic.Uint64
	batchDurationNS  atomic.Uint64
	maxBatchDuration atomic.Uint64
	lastBatchUnix    atomic.Int64
	projectedRecords atomic.Uint64
	projectionErrors atomic.Uint64
}

type writerRequest struct {
	operation *operation
	snapshot  bool
	done      chan writerResult
}

type writerResult struct {
	value any
	err   error
}

func normalizeConfig(config Config) Config {
	if config.Directory == "" {
		config.Directory = filepath.Join("data", "account")
	}
	if config.QueueDepth <= 0 {
		config.QueueDepth = defaultAccountQueueDepth
	}
	if config.MaxBatchSize <= 0 {
		config.MaxBatchSize = defaultAccountMaxBatchSize
	}
	if config.MaxBatchSize > config.QueueDepth {
		config.MaxBatchSize = config.QueueDepth
	}
	if config.MaxBatchDelay <= 0 {
		config.MaxBatchDelay = defaultAccountMaxBatchDelay
	}
	if config.SnapshotInterval <= 0 {
		config.SnapshotInterval = defaultAccountSnapshotInterval
	}
	if config.ProjectionCursorInterval <= 0 {
		config.ProjectionCursorInterval = defaultAccountProjectionCursorEvery
	}
	if config.ProjectionBatchSize <= 0 {
		config.ProjectionBatchSize = defaultAccountProjectionBatchSize
	}
	if config.HistoryLimit <= 0 {
		config.HistoryLimit = defaultAccountHistoryLimit
	}
	if config.MaxProjectionLag == 0 {
		config.MaxProjectionLag = defaultAccountProjectionLag
	}
	if config.ProjectionLowWatermark == 0 {
		config.ProjectionLowWatermark = config.MaxProjectionLag / 4
	}
	if config.ProjectionLowWatermark >= config.MaxProjectionLag {
		config.ProjectionLowWatermark = config.MaxProjectionLag - config.MaxProjectionLag/16
	}
	if config.ProjectionDrainTimeout <= 0 {
		config.ProjectionDrainTimeout = defaultAccountProjectionDrain
	}
	if config.SnapshotProjectionTimeout <= 0 {
		config.SnapshotProjectionTimeout = config.ProjectionDrainTimeout
	}
	if config.WALAppendTimeout <= 0 {
		config.WALAppendTimeout = defaultAccountWALAppendTimeout
	}
	if config.BalanceProjectionInterval <= 0 {
		config.BalanceProjectionInterval = defaultAccountBalanceProjectionEvery
	}
	return config
}

func validateConfig(config Config) error {
	if config.Directory == "" {
		return errors.New("account durable: directory must not be empty")
	}
	if config.QueueDepth <= 0 || config.MaxBatchSize <= 0 || config.MaxBatchDelay <= 0 {
		return errors.New("account durable: queue and batch options must be positive")
	}
	if config.SnapshotInterval <= 0 || config.ProjectionCursorInterval <= 0 {
		return errors.New("account durable: snapshot and cursor intervals must be positive")
	}
	if config.ProjectionBatchSize <= 0 {
		return errors.New("account durable: projection batch size must be positive")
	}
	return nil
}

func Open(config Config) (*Store, error) {
	config = normalizeConfig(config)
	if config.Projection == nil {
		return nil, errors.New("account durable: projection store is required")
	}
	if config.CompactBalanceProjection {
		if _, ok := config.Projection.(account.BalanceProjector); !ok {
			return nil, errors.New("account durable: compact balance projection is not supported by the projection store")
		}
	}
	if err := validateConfig(config); err != nil {
		return nil, err
	}

	memory := account.NewMemoryStore(account.MemoryStoreOptions{
		KeepLedger:   false,
		HistoryLimit: config.HistoryLimit,
	})
	snapshotPath := filepath.Join(config.Directory, "snapshot.gob")
	snapshot, err := loadSnapshot(snapshotPath)
	hasSnapshot := err == nil
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if hasSnapshot {
		if err := memory.RestoreState(snapshot.State); err != nil {
			return nil, err
		}
	}

	walDir := filepath.Join(config.Directory, "wal")
	journal, err := wal.Open(walDir, config.WALOptions)
	if err != nil {
		return nil, fmt.Errorf("account durable: open WAL: %w", err)
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = journal.Close()
		}
	}()

	baseIndex, err := journal.BaseIndex()
	if err != nil {
		return nil, fmt.Errorf("account durable: read WAL base: %w", err)
	}
	if baseIndex == 0 {
		baseIndex = 1
	}
	replayStart := baseIndex
	if hasSnapshot {
		if snapshot.WALIndex+1 < baseIndex {
			return nil, fmt.Errorf(
				"account durable: snapshot index %d predates WAL base %d",
				snapshot.WALIndex,
				baseIndex,
			)
		}
		if snapshot.WALIndex+1 > replayStart {
			replayStart = snapshot.WALIndex + 1
		}
	} else if baseIndex > 1 {
		return nil, fmt.Errorf(
			"account durable: WAL base %d has no matching snapshot",
			baseIndex,
		)
	}
	var replayed uint64
	if err := journal.IterateFrom(replayStart, func(record wal.Record) error {
		op, err := decodeOperation(record.Data)
		if err != nil {
			return err
		}
		if _, err := op.applyMemory(context.Background(), memory); err != nil &&
			!account.IsDomainError(err) {
			return fmt.Errorf(
				"account durable: replay operation %d: %w",
				record.Index,
				err,
			)
		}
		replayed = record.Index
		return nil
	}); err != nil {
		return nil, fmt.Errorf("account durable: replay WAL: %w", err)
	}
	lastIndex, err := journal.LastIndex()
	if err != nil {
		return nil, fmt.Errorf("account durable: read WAL tail: %w", err)
	}
	if replayed > lastIndex {
		lastIndex = replayed
	}

	cursorPath := filepath.Join(config.Directory, "projection.cursor")
	cursor, err := loadProjectionCursor(cursorPath)
	if err != nil {
		return nil, err
	}
	if cursor == 0 {
		cursor = baseIndex - 1
	}
	if cursor+1 < baseIndex {
		return nil, fmt.Errorf(
			"account durable: projection cursor %d predates WAL base %d",
			cursor,
			baseIndex,
		)
	}
	if cursor > lastIndex {
		return nil, fmt.Errorf(
			"account durable: projection cursor %d is ahead of WAL tail %d",
			cursor,
			lastIndex,
		)
	}
	follower, err := wal.NewFollower(walDir, cursor+1)
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithCancel(context.Background())
	store := &Store{
		config:          config,
		memory:          memory,
		journal:         journal,
		follower:        follower,
		projection:      config.Projection,
		walDir:          walDir,
		snapshotPath:    snapshotPath,
		cursorPath:      cursorPath,
		queue:           make(chan *writerRequest, config.QueueDepth),
		stop:            make(chan struct{}),
		wake:            make(chan struct{}),
		writerDone:      make(chan struct{}),
		projectorDone:   make(chan struct{}),
		snapshotDone:    make(chan struct{}),
		ctx:             ctx,
		cancel:          cancel,
		persistedCursor: cursor,
	}
	store.unifiedCond = sync.NewCond(&store.unifiedOrderMu)
	if hasSnapshot {
		store.unifiedIndex.Store(snapshot.CommandIndex)
		store.snapshotCommand.Store(snapshot.CommandIndex)
	}
	store.projectedIndex.Store(cursor)
	if hasSnapshot {
		store.snapshotIndex.Store(snapshot.WALIndex)
	}
	go store.runWriter()
	go store.runProjector()
	go store.runSnapshotter()
	cleanup = false
	return store, nil
}

func (s *Store) EnsureAccount(
	ctx context.Context,
	userID int64,
	currency string,
	updatedAt int64,
) (account.BalanceSnapshot, error) {
	result, err := s.submit(ctx, operation{
		Kind:      operationEnsureAccount,
		UserID:    userID,
		Currency:  currency,
		UpdatedAt: updatedAt,
	}, false)
	if err != nil {
		return account.BalanceSnapshot{}, err
	}
	balance, _ := result.value.(account.BalanceSnapshot)
	return balance, result.err
}

func (s *Store) EnsureAccounts(
	ctx context.Context,
	userID int64,
	currencies []string,
	updatedAt int64,
) ([]account.BalanceSnapshot, error) {
	result, err := s.submit(ctx, operation{
		Kind:       operationEnsureAccounts,
		UserID:     userID,
		Currencies: append([]string(nil), currencies...),
		UpdatedAt:  updatedAt,
	}, false)
	if err != nil {
		return nil, err
	}
	balances, _ := result.value.([]account.BalanceSnapshot)
	return balances, result.err
}

func (s *Store) CreditDeposit(
	ctx context.Context,
	reference string,
	userID int64,
	currency string,
	amount account.Amount,
	createdAt int64,
) (account.BalanceSnapshot, error) {
	result, err := s.submit(ctx, operation{
		Kind:      operationCreditDeposit,
		UserID:    userID,
		Currency:  currency,
		Reference: reference,
		Amount:    amount,
		CreatedAt: createdAt,
	}, false)
	if err != nil {
		return account.BalanceSnapshot{}, err
	}
	balance, _ := result.value.(account.BalanceSnapshot)
	return balance, result.err
}

func (s *Store) Balance(
	ctx context.Context,
	userID int64,
	currency string,
) (account.BalanceSnapshot, error) {
	return s.memory.Balance(ctx, userID, currency)
}

func (s *Store) ListBalances(
	ctx context.Context,
	userID int64,
) ([]account.BalanceSnapshot, error) {
	return s.memory.ListBalances(ctx, userID)
}

func (s *Store) Reserve(
	ctx context.Context,
	reservationID string,
	userID int64,
	currency string,
	amount account.Amount,
	createdAt int64,
) error {
	result, err := s.submit(ctx, operation{
		Kind:          operationReserve,
		UserID:        userID,
		Currency:      currency,
		ReservationID: reservationID,
		Amount:        amount,
		CreatedAt:     createdAt,
	}, true)
	if err != nil {
		return err
	}
	return result.err
}

func (s *Store) ReleaseReservation(
	ctx context.Context,
	reservationID string,
	createdAt int64,
) (account.Amount, error) {
	result, err := s.submit(ctx, operation{
		Kind:          operationReleaseReservation,
		ReservationID: reservationID,
		CreatedAt:     createdAt,
	}, false)
	if err != nil {
		return 0, err
	}
	amount, _ := result.value.(account.Amount)
	return amount, result.err
}

func (s *Store) SettleWithdrawal(
	ctx context.Context,
	reference string,
	reservationID string,
	createdAt int64,
) error {
	result, err := s.submit(ctx, operation{
		Kind:          operationSettleWithdrawal,
		Reference:     reference,
		ReservationID: reservationID,
		CreatedAt:     createdAt,
	}, false)
	if err != nil {
		return err
	}
	return result.err
}

func (s *Store) ReleaseWithdrawal(
	ctx context.Context,
	reference string,
	reservationID string,
	createdAt int64,
) error {
	result, err := s.submit(ctx, operation{
		Kind:          operationReleaseWithdrawal,
		Reference:     reference,
		ReservationID: reservationID,
		CreatedAt:     createdAt,
	}, false)
	if err != nil {
		return err
	}
	return result.err
}

func (s *Store) SettleReservation(
	ctx context.Context,
	reference string,
	reservationID string,
	toUserID int64,
	amount account.Amount,
	createdAt int64,
) error {
	result, err := s.submit(ctx, operation{
		Kind:          operationSettleReservation,
		Reference:     reference,
		ReservationID: reservationID,
		ToUserID:      toUserID,
		Amount:        amount,
		CreatedAt:     createdAt,
	}, false)
	if err != nil {
		return err
	}
	return result.err
}

func (s *Store) SettleTrade(
	ctx context.Context,
	settlement account.TradeSettlement,
	createdAt int64,
) error {
	result, err := s.submit(ctx, operation{
		Kind:       operationSettleTrade,
		Settlement: settlement,
		CreatedAt:  createdAt,
	}, false)
	if err != nil {
		return err
	}
	return result.err
}

func (s *Store) ReserveBatch(
	ctx context.Context,
	requests []account.ReservationRequest,
	createdAt int64,
) []error {
	result, err := s.submit(ctx, operation{
		Kind:         operationReserveBatch,
		Reservations: append([]account.ReservationRequest(nil), requests...),
		CreatedAt:    createdAt,
	}, true)
	if err != nil {
		results := make([]error, len(requests))
		for i := range results {
			results[i] = err
		}
		return results
	}
	results, _ := result.value.(batchErrors)
	if len(results) != len(requests) {
		results = make([]error, len(requests))
		for i := range results {
			results[i] = fmt.Errorf("account durable: missing batch reservation result")
		}
	}
	return results
}

func (s *Store) ReleaseReservations(
	ctx context.Context,
	reservationIDs []string,
	createdAt int64,
) ([]account.Amount, []error) {
	result, err := s.submit(ctx, operation{
		Kind:                  operationReleaseReservations,
		ReleaseReservationIDs: append([]string(nil), reservationIDs...),
		CreatedAt:             createdAt,
	}, false)
	if err != nil {
		errs := make([]error, len(reservationIDs))
		for i := range errs {
			errs[i] = err
		}
		return make([]account.Amount, len(reservationIDs)), errs
	}
	released, _ := result.value.(releaseBatchResult)
	if len(released.Amounts) != len(reservationIDs) ||
		len(released.Errors) != len(reservationIDs) {
		errs := make([]error, len(reservationIDs))
		for i := range errs {
			errs[i] = fmt.Errorf("account durable: missing batch release result")
		}
		return make([]account.Amount, len(reservationIDs)), errs
	}
	return released.Amounts, released.Errors
}

func (s *Store) SettleTrades(
	ctx context.Context,
	settlements []account.TradeSettlement,
	createdAt int64,
) error {
	result, err := s.submit(ctx, operation{
		Kind:        operationSettleTrades,
		Settlements: append([]account.TradeSettlement(nil), settlements...),
		CreatedAt:   createdAt,
	}, false)
	if err != nil {
		return err
	}
	return result.err
}

func (s *Store) Ledger(ctx context.Context) ([]account.LedgerEntry, error) {
	lastIndex, err := s.journal.LastIndex()
	if err != nil {
		return nil, err
	}
	if err := s.waitProjected(ctx, lastIndex); err != nil {
		return nil, err
	}
	return s.projection.Ledger(ctx)
}

func (s *Store) AccountStats() account.RuntimeStats {
	durable := s.journal.DurableIndex()
	projected := s.projectedIndex.Load()
	lag := uint64(0)
	if durable > projected {
		lag = durable - projected
	}
	return account.RuntimeStats{
		QueueDepth:          int64(len(s.queue)),
		QueueCapacity:       int64(cap(s.queue)),
		QueuedTotal:         s.queuedTotal.Load(),
		RejectedTotal:       s.rejectedTotal.Load(),
		Batches:             s.batches.Load(),
		Commands:            s.requests.Load(),
		DomainErrors:        s.domainErrors.Load(),
		FailedBatches:       s.failedBatches.Load(),
		MaxBatch:            s.maxBatch.Load(),
		BatchDurationNS:     s.batchDurationNS.Load(),
		MaxBatchDurationNS:  s.maxBatchDuration.Load(),
		LastBatchUnix:       s.lastBatchUnix.Load(),
		DurableIndex:        durable,
		ProjectionIndex:     projected,
		ProjectionLag:       lag,
		SnapshotIndex:       s.snapshotIndex.Load(),
		UnifiedCommandIndex: s.unifiedIndex.Load(),
		ProjectionErrors:    s.projectionErrors.Load(),
	}
}

func (s *Store) CaptureSnapshot(ctx context.Context) error {
	return s.captureAndPublishSnapshot(ctx)
}

func (s *Store) BeginUnifiedTransaction(commandIndex uint64) error {
	if s.unifiedCond == nil {
		return errors.New("account durable: unified transaction manager unavailable")
	}
	s.unifiedOrderMu.Lock()
	for {
		s.stateMu.RLock()
		closed := s.closed
		s.stateMu.RUnlock()
		if closed {
			s.unifiedOrderMu.Unlock()
			return ErrClosed
		}
		current := s.unifiedIndex.Load()
		if commandIndex == current+1 {
			break
		}
		if commandIndex <= current {
			s.unifiedOrderMu.Unlock()
			return fmt.Errorf(
				"account durable: unified command index %d is not after %d",
				commandIndex,
				current,
			)
		}
		s.unifiedCond.Wait()
	}
	s.unifiedOrderMu.Unlock()

	s.unifiedMu.Lock()
	s.stateMu.RLock()
	closed := s.closed
	s.stateMu.RUnlock()
	if closed {
		s.unifiedMu.Unlock()
		return ErrClosed
	}
	s.unifiedActive = true
	return nil
}

func (s *Store) ApplyUnifiedMutations(
	ctx context.Context,
	mutations []account.Mutation,
) []error {
	results := make([]error, len(mutations))
	if !s.unifiedActive {
		err := errors.New("account durable: unified transaction is not active")
		for i := range results {
			results[i] = err
		}
		return results
	}
	if ctx == nil {
		ctx = context.Background()
	}
	for i, mutation := range mutations {
		op := operation(mutation)
		value, err := op.applyMemory(ctx, s.memory)
		s.recordDomainResult(value, err)
		results[i] = err
	}
	return results
}

func (s *Store) FinishUnifiedTransaction(commandIndex uint64) error {
	if !s.unifiedActive {
		return errors.New("account durable: unified transaction is not active")
	}
	s.unifiedOrderMu.Lock()
	current := s.unifiedIndex.Load()
	if commandIndex != current+1 {
		s.unifiedOrderMu.Unlock()
		s.unifiedActive = false
		s.unifiedMu.Unlock()
		s.unifiedCond.Broadcast()
		return fmt.Errorf(
			"account durable: finish unified command index %d after %d",
			commandIndex,
			current,
		)
	}
	s.unifiedIndex.Store(commandIndex)
	s.unifiedCond.Broadcast()
	s.unifiedOrderMu.Unlock()
	s.unifiedActive = false
	s.unifiedMu.Unlock()
	return nil
}

func (s *Store) AbortUnifiedTransaction() {
	if !s.unifiedActive {
		return
	}
	s.unifiedActive = false
	s.unifiedMu.Unlock()
	s.unifiedOrderMu.Lock()
	s.unifiedCond.Broadcast()
	s.unifiedOrderMu.Unlock()
}

func (s *Store) UnifiedCommandIndex() uint64 {
	return s.unifiedIndex.Load()
}

func (s *Store) submit(
	ctx context.Context,
	op operation,
	waitForProjection bool,
) (writerResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return writerResult{}, err
	}
	if waitForProjection {
		if err := s.waitProjectionLag(ctx); err != nil {
			return writerResult{}, err
		}
	}
	request := &writerRequest{
		operation: &op,
		done:      make(chan writerResult, 1),
	}
	return s.enqueueAndWait(ctx, request)
}

func (s *Store) enqueueAndWait(
	ctx context.Context,
	request *writerRequest,
) (writerResult, error) {
	s.stateMu.RLock()
	if s.closed {
		s.stateMu.RUnlock()
		return writerResult{}, ErrClosed
	}
	select {
	case s.queue <- request:
		s.queuedTotal.Add(1)
		s.stateMu.RUnlock()
	case <-ctx.Done():
		s.rejectedTotal.Add(1)
		s.stateMu.RUnlock()
		return writerResult{}, ctx.Err()
	}
	result := <-request.done
	return result, nil
}

func (s *Store) waitProjectionLag(ctx context.Context) error {
	if s.config.CompactBalanceProjection {
		return nil
	}
	if barrier := s.snapshotBarrier.Load(); barrier > 0 {
		return s.waitProjected(ctx, barrier)
	}
	limit := s.config.MaxProjectionLag
	if limit == 0 {
		return nil
	}
	throttled := false
	for {
		durable := s.journal.DurableIndex()
		projected := s.projectedIndex.Load()
		lag := uint64(0)
		if durable > projected {
			lag = durable - projected
		}
		if lag >= limit {
			if s.config.RejectProjectionOverload {
				return ErrProjectionOverloaded
			}
			throttled = true
		}
		if !throttled && lag < limit {
			return nil
		}
		if throttled && lag < limit {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.waitChannel():
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func (s *Store) runWriter() {
	defer close(s.writerDone)
	var (
		carry       *writerRequest
		queueClosed bool
	)
	for {
		var first *writerRequest
		if carry != nil {
			first = carry
			carry = nil
		} else {
			if queueClosed {
				return
			}
			var ok bool
			first, ok = <-s.queue
			if !ok {
				return
			}
		}
		if first.snapshot {
			s.handleSnapshot(first)
			continue
		}

		batch := []*writerRequest{first}
		timer := time.NewTimer(s.config.MaxBatchDelay)
	collect:
		for len(batch) < s.config.MaxBatchSize {
			select {
			case request, ok := <-s.queue:
				if !ok {
					queueClosed = true
					break collect
				}
				if request.snapshot {
					carry = request
					break collect
				}
				batch = append(batch, request)
			case <-timer.C:
				break collect
			}
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		s.processWriterBatch(batch)
	}
}

func (s *Store) processWriterBatch(batch []*writerRequest) {
	started := time.Now()
	payloads := make([][]byte, len(batch))
	for i, request := range batch {
		payload, err := encodeOperation(*request.operation)
		if err != nil {
			s.completeWriterError(batch, err)
			return
		}
		payloads[i] = payload
	}
	ctx, cancel := context.WithTimeout(context.Background(), s.config.WALAppendTimeout)
	future, err := s.journal.AppendBatch(ctx, wal.Batch{
		Payloads:    payloads,
		SkipIndexes: true,
	})
	if err == nil {
		_, err = future.Wait(context.Background())
	}
	cancel()
	if err != nil {
		s.failedBatches.Add(1)
		s.completeWriterError(batch, err)
		return
	}

	for _, request := range batch {
		value, applyErr := request.operation.applyMemory(context.Background(), s.memory)
		result := writerResult{value: value, err: applyErr}
		s.recordDomainResult(value, applyErr)
		request.done <- result
	}
	duration := uint64(time.Since(started))
	s.batches.Add(1)
	s.requests.Add(uint64(len(batch)))
	s.batchDurationNS.Add(duration)
	updateMax(&s.maxBatch, uint64(len(batch)))
	updateMax(&s.maxBatchDuration, duration)
	s.lastBatchUnix.Store(time.Now().Unix())
}

func (s *Store) completeWriterError(batch []*writerRequest, err error) {
	for _, request := range batch {
		request.done <- writerResult{err: err}
	}
}

func (s *Store) recordDomainResult(value any, err error) {
	if err != nil && account.IsDomainError(err) {
		s.domainErrors.Add(1)
	}
	switch result := value.(type) {
	case batchErrors:
		for _, requestErr := range result {
			if account.IsDomainError(requestErr) {
				s.domainErrors.Add(1)
			}
		}
	case releaseBatchResult:
		for _, requestErr := range result.Errors {
			if account.IsDomainError(requestErr) {
				s.domainErrors.Add(1)
			}
		}
	}
}

func (s *Store) handleSnapshot(request *writerRequest) {
	s.unifiedMu.Lock()
	defer s.unifiedMu.Unlock()
	lastIndex, err := s.journal.LastIndex()
	if err != nil {
		request.done <- writerResult{err: err}
		return
	}
	request.done <- writerResult{value: snapshotEnvelope{
		WALIndex:     lastIndex,
		CommandIndex: s.unifiedIndex.Load(),
		State:        s.memory.ExportState(),
	}}
}

func (s *Store) runProjector() {
	defer close(s.projectorDone)
	if s.config.CompactBalanceProjection {
		s.runCompactProjector()
		return
	}
	lastPersist := time.Now()
	for {
		durable := s.journal.DurableIndex()
		start := s.follower.NextIndex()
		if durable < start {
			select {
			case <-s.ctx.Done():
				return
			case <-time.After(10 * time.Millisecond):
			}
			continue
		}
		maxIndex := durable
		if count := uint64(s.config.ProjectionBatchSize); durable-start+1 > count {
			maxIndex = start + count - 1
		}
		records := make([]projectionRecord, 0, s.config.ProjectionBatchSize)
		_, pollErr := s.follower.Poll(s.ctx, maxIndex, func(record wal.Record) error {
			op, err := decodeOperation(record.Data)
			if err != nil {
				return err
			}
			records = append(records, projectionRecord{index: record.Index, operation: op})
			return nil
		})
		err := pollErr
		if err == nil && len(records) > 0 {
			err = s.applyProjectionBatch(records)
		}
		if err != nil {
			if s.ctx.Err() != nil {
				return
			}
			s.projectionErrors.Add(1)
			if s.follower != nil {
				_ = s.follower.Close()
			}
			s.follower, _ = wal.NewFollower(s.walDir, start)
			log.Printf("account durable: projection stopped at index %d: %v", s.follower.NextIndex()-1, err)
			select {
			case <-s.ctx.Done():
				return
			case <-time.After(time.Second):
			}
			continue
		}
		if len(records) > 0 {
			last := records[len(records)-1].index
			s.projectedIndex.Store(last)
			s.projectedRecords.Add(uint64(len(records)))
			s.signalWake()
		}
		if len(records) > 0 || time.Since(lastPersist) >= s.config.ProjectionCursorInterval {
			if err := s.persistCursor(s.projectedIndex.Load()); err != nil {
				log.Printf("account durable: persist projection cursor: %v", err)
			}
			lastPersist = time.Now()
		}
		if len(records) == 0 {
			select {
			case <-s.ctx.Done():
				return
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
}

func (s *Store) runCompactProjector() {
	ticker := time.NewTicker(s.config.BalanceProjectionInterval)
	defer ticker.Stop()
	if err := s.projectCompactBalances(s.ctx, true); err != nil && s.ctx.Err() == nil {
		s.projectionErrors.Add(1)
		log.Printf("account durable: compact balance projection failed: %v", err)
	}
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-ticker.C:
			if err := s.projectCompactBalances(s.ctx, false); err != nil && s.ctx.Err() == nil {
				s.projectionErrors.Add(1)
				log.Printf("account durable: compact balance projection failed: %v", err)
			}
		}
	}
}

func (s *Store) projectCompactBalances(ctx context.Context, all bool) error {
	s.projectMu.Lock()
	defer s.projectMu.Unlock()

	projector, ok := s.projection.(account.BalanceProjector)
	if !ok {
		return errors.New("account durable: projection does not support compact balances")
	}
	durable := s.journal.DurableIndex()
	var (
		balances []account.BalanceSnapshot
		version  uint64
	)
	if all {
		balances, version = s.memory.AllBalances()
	} else {
		balances, version = s.memory.ChangedBalances()
	}
	if len(balances) > 0 {
		projectCtx, cancel := context.WithTimeout(ctx, s.config.ProjectionDrainTimeout)
		err := projector.ProjectBalances(projectCtx, balances)
		cancel()
		if err != nil {
			return err
		}
		s.memory.AckChangedBalances(version)
	}
	if durable > 0 && durable != s.projectedIndex.Load() {
		if err := s.persistCursor(durable); err != nil {
			return err
		}
		s.projectedIndex.Store(durable)
		s.signalWake()
	}
	return nil
}

type projectionRecord struct {
	index     uint64
	operation operation
}

func (s *Store) applyProjectionBatch(records []projectionRecord) error {
	if applier, ok := s.projection.(account.BatchMutationApplier); ok {
		mutations := make([]account.Mutation, len(records))
		for i, record := range records {
			mutations[i] = account.Mutation(record.operation)
		}
		results := applier.ApplyMutations(s.ctx, mutations)
		if len(results) != len(records) {
			return fmt.Errorf(
				"account durable: projection returned %d results for %d mutations",
				len(results),
				len(records),
			)
		}
		for _, result := range results {
			if result != nil && !account.IsDomainError(result) {
				return result
			}
		}
		return nil
	}
	for _, record := range records {
		if err := record.operation.applyProjection(s.ctx, s.projection); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) runSnapshotter() {
	defer close(s.snapshotDone)
	ticker := time.NewTicker(s.config.SnapshotInterval)
	defer ticker.Stop()
	for {
		select {
		case <-s.stop:
			return
		case <-s.ctx.Done():
			return
		case <-ticker.C:
			ctx, cancel := context.WithTimeout(
				context.Background(),
				s.config.SnapshotProjectionTimeout,
			)
			err := s.captureAndPublishSnapshot(ctx)
			cancel()
			if err != nil {
				log.Printf("account durable: snapshot failed: %v", err)
			}
		}
	}
}

func (s *Store) captureAndPublishSnapshot(ctx context.Context) error {
	request := &writerRequest{
		snapshot: true,
		done:     make(chan writerResult, 1),
	}
	result, err := s.enqueueAndWait(ctx, request)
	if err != nil {
		return err
	}
	if result.err != nil {
		return result.err
	}
	snapshot, ok := result.value.(snapshotEnvelope)
	if !ok {
		return errors.New("account durable: invalid snapshot result")
	}
	if snapshot.WALIndex <= s.snapshotIndex.Load() &&
		snapshot.CommandIndex <= s.snapshotCommand.Load() {
		return nil
	}
	if err := writeSnapshot(s.snapshotPath, snapshot); err != nil {
		return err
	}
	s.snapshotIndex.Store(snapshot.WALIndex)
	s.snapshotCommand.Store(snapshot.CommandIndex)
	if s.config.CompactBalanceProjection {
		if err := s.projectCompactBalances(ctx, true); err != nil {
			return fmt.Errorf("account durable: project snapshot balances: %w", err)
		}
	} else {
		if s.projectedIndex.Load() < snapshot.WALIndex {
			s.snapshotBarrier.Store(snapshot.WALIndex)
			defer s.snapshotBarrier.Store(0)
		}
		if err := s.waitProjected(ctx, snapshot.WALIndex); err != nil {
			return fmt.Errorf(
				"account durable: projection has not reached snapshot %d: %w",
				snapshot.WALIndex,
				err,
			)
		}
	}
	if snapshot.WALIndex == 0 {
		return nil
	}
	return s.truncateThrough(snapshot.WALIndex)
}

func (s *Store) waitProjected(ctx context.Context, index uint64) error {
	if index == 0 {
		return nil
	}
	for s.projectedIndex.Load() < index {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.waitChannel():
		case <-time.After(5 * time.Millisecond):
		}
	}
	return nil
}

func (s *Store) truncateThrough(index uint64) error {
	s.truncateMu.Lock()
	defer s.truncateMu.Unlock()
	if err := s.persistCursor(s.projectedIndex.Load()); err != nil {
		return err
	}
	base, err := s.journal.BaseIndex()
	if err != nil {
		return err
	}
	if index+1 <= base {
		return nil
	}
	return s.journal.TruncateBefore(index + 1)
}

func (s *Store) persistCursor(index uint64) error {
	s.cursorMu.Lock()
	defer s.cursorMu.Unlock()
	if index <= s.persistedCursor {
		return nil
	}
	if err := writeProjectionCursor(s.cursorPath, index); err != nil {
		return err
	}
	s.persistedCursor = index
	return nil
}

func (s *Store) signalWake() {
	s.wakeMu.Lock()
	close(s.wake)
	s.wake = make(chan struct{})
	s.wakeMu.Unlock()
}

func (s *Store) waitChannel() <-chan struct{} {
	s.wakeMu.Lock()
	channel := s.wake
	s.wakeMu.Unlock()
	return channel
}

func updateMax(target *atomic.Uint64, value uint64) {
	for {
		current := target.Load()
		if value <= current || target.CompareAndSwap(current, value) {
			return
		}
	}
}

func (s *Store) Close() error {
	if s == nil {
		return nil
	}
	s.stateMu.Lock()
	if s.closed {
		s.stateMu.Unlock()
		return nil
	}
	s.closed = true
	close(s.stop)
	close(s.queue)
	s.stateMu.Unlock()
	if s.unifiedCond != nil {
		s.unifiedOrderMu.Lock()
		s.unifiedCond.Broadcast()
		s.unifiedOrderMu.Unlock()
	}

	<-s.writerDone
	<-s.snapshotDone
	lastIndex, err := s.journal.LastIndex()
	if err != nil {
		s.cancel()
		<-s.projectorDone
		_ = s.follower.Close()
		_ = s.journal.Close()
		return err
	}
	s.unifiedMu.Lock()
	commandIndex := s.unifiedIndex.Load()
	state := s.memory.ExportState()
	s.unifiedMu.Unlock()
	if lastIndex > s.snapshotIndex.Load() || commandIndex > s.snapshotCommand.Load() {
		snapshot := snapshotEnvelope{
			WALIndex:     lastIndex,
			CommandIndex: commandIndex,
			State:        state,
		}
		if err := writeSnapshot(s.snapshotPath, snapshot); err != nil {
			err = fmt.Errorf("account durable: write final snapshot: %w", err)
		} else {
			s.snapshotIndex.Store(lastIndex)
			s.snapshotCommand.Store(commandIndex)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), s.config.ProjectionDrainTimeout)
	var projectionErr error
	if s.config.CompactBalanceProjection {
		projectionErr = s.projectCompactBalances(ctx, true)
	} else {
		projectionErr = s.waitProjected(ctx, lastIndex)
	}
	cancel()
	if projectionErr == nil {
		projectionErr = s.truncateThrough(lastIndex)
	}
	s.cancel()
	<-s.projectorDone
	followerErr := s.follower.Close()
	closeErr := s.journal.Close()
	if projectionErr != nil {
		return fmt.Errorf("account durable: drain projection: %w", projectionErr)
	}
	if err != nil {
		return err
	}
	if followerErr != nil {
		return followerErr
	}
	return closeErr
}
