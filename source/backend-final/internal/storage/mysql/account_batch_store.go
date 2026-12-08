package mysqlstorage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/ringbuffer/mpsc"
	"github.com/jmoiron/sqlx"
)

const (
	defaultAccountBatchQueueDepth = 65_536
	defaultAccountBatchSize       = 512
	defaultAccountBatchDelay      = 250 * time.Microsecond
	defaultAccountBatchTimeout    = 10 * time.Second
)

// AccountBatchOptions controls the account single-writer executor.
type AccountBatchOptions struct {
	QueueDepth         int
	MaxBatchSize       int
	MaxBatchDelay      time.Duration
	TransactionTimeout time.Duration
}

func AccountBatchOptionsFromEnv() (AccountBatchOptions, error) {
	options := AccountBatchOptions{}
	var err error
	if options.QueueDepth, err = envPositiveInt(
		"EXCHANGE_ACCOUNT_BATCH_QUEUE_DEPTH",
		defaultAccountBatchQueueDepth,
	); err != nil {
		return AccountBatchOptions{}, err
	}
	if options.MaxBatchSize, err = envPositiveInt(
		"EXCHANGE_ACCOUNT_BATCH_SIZE",
		defaultAccountBatchSize,
	); err != nil {
		return AccountBatchOptions{}, err
	}
	if options.MaxBatchDelay, err = envPositiveDuration(
		"EXCHANGE_ACCOUNT_BATCH_DELAY",
		defaultAccountBatchDelay,
	); err != nil {
		return AccountBatchOptions{}, err
	}
	if options.TransactionTimeout, err = envPositiveDuration(
		"EXCHANGE_ACCOUNT_BATCH_TIMEOUT",
		defaultAccountBatchTimeout,
	); err != nil {
		return AccountBatchOptions{}, err
	}
	return options.normalized(), nil
}

func (o AccountBatchOptions) normalized() AccountBatchOptions {
	if o.QueueDepth <= 0 {
		o.QueueDepth = defaultAccountBatchQueueDepth
	}
	if o.MaxBatchSize <= 0 {
		o.MaxBatchSize = defaultAccountBatchSize
	}
	if o.MaxBatchSize > o.QueueDepth {
		o.MaxBatchSize = o.QueueDepth
	}
	if o.MaxBatchDelay <= 0 {
		o.MaxBatchDelay = defaultAccountBatchDelay
	}
	if o.TransactionTimeout <= 0 {
		o.TransactionTimeout = defaultAccountBatchTimeout
	}
	return o
}

func envPositiveInt(name string, fallback int) (int, error) {
	value := os.Getenv(name)
	if value == "" {
		return fallback, nil
	}
	parsed, err := strconv.Atoi(value)
	if err != nil || parsed <= 0 {
		return 0, fmt.Errorf("%s must be a positive integer", name)
	}
	return parsed, nil
}

func envPositiveDuration(name string, fallback time.Duration) (time.Duration, error) {
	value := os.Getenv(name)
	if value == "" {
		return fallback, nil
	}
	parsed, err := time.ParseDuration(value)
	if err != nil || parsed <= 0 {
		return 0, fmt.Errorf("%s must be a positive duration", name)
	}
	return parsed, nil
}

type accountBatchRequest struct {
	ctx   context.Context
	apply func(context.Context, *sqlx.Tx) error
	done  chan error
}

type accountBatchExecutor func(context.Context, []*accountBatchRequest) []error

// AccountBatchStore serializes all account mutations through one bounded
// queue. Commands in the same batch share one MySQL transaction, so concurrent
// requests never race for the same user_assets row lock.
type AccountBatchStore struct {
	dao      *AccountDAO
	options  AccountBatchOptions
	queue    *mpsc.Queue[*accountBatchRequest]
	space    chan struct{}
	shutdown chan struct{}
	done     chan struct{}
	execute  accountBatchExecutor

	stateMu sync.RWMutex
	closed  bool

	queuedTotal        atomic.Uint64
	canceledTotal      atomic.Uint64
	rejectedTotal      atomic.Uint64
	batches            atomic.Uint64
	commands           atomic.Uint64
	domainErrors       atomic.Uint64
	failedBatches      atomic.Uint64
	maxBatch           atomic.Uint64
	batchDurationNS    atomic.Uint64
	maxBatchDurationNS atomic.Uint64
	lastBatchUnix      atomic.Int64
}

func NewAccountBatchStore(
	dao *AccountDAO,
	options ...AccountBatchOptions,
) (*AccountBatchStore, error) {
	if dao == nil {
		return nil, fmt.Errorf("mysql account batch store: DAO must not be nil")
	}
	var config AccountBatchOptions
	if len(options) > 0 {
		config = options[0]
	}
	store := newAccountBatchStore(config, nil)
	store.dao = dao
	store.execute = store.executeDatabaseBatch
	go store.run()
	return store, nil
}

func newAccountBatchStore(
	options AccountBatchOptions,
	executor accountBatchExecutor,
) *AccountBatchStore {
	options = options.normalized()
	store := &AccountBatchStore{
		options:  options,
		queue:    mpsc.New[*accountBatchRequest](uint64(options.QueueDepth)),
		space:    make(chan struct{}, 1),
		shutdown: make(chan struct{}),
		done:     make(chan struct{}),
		execute:  executor,
	}
	if store.execute == nil {
		store.execute = func(_ context.Context, requests []*accountBatchRequest) []error {
			results := make([]error, len(requests))
			for i := range requests {
				results[i] = fmt.Errorf("mysql account batch store: executor is not configured")
			}
			return results
		}
	}
	return store
}

func (s *AccountBatchStore) EnsureAccount(
	ctx context.Context,
	userID int64,
	currency string,
	updatedAt int64,
) (account.BalanceSnapshot, error) {
	var snapshot account.BalanceSnapshot
	err := s.submit(ctx, func(ctx context.Context, tx *sqlx.Tx) error {
		var err error
		snapshot, err = ensureAccount(ctx, tx, userID, currency, updatedAt)
		return err
	})
	return snapshot, err
}

func (s *AccountBatchStore) EnsureAccounts(
	ctx context.Context,
	userID int64,
	currencies []string,
	updatedAt int64,
) ([]account.BalanceSnapshot, error) {
	var snapshots []account.BalanceSnapshot
	err := s.submit(ctx, func(ctx context.Context, tx *sqlx.Tx) error {
		snapshots = make([]account.BalanceSnapshot, 0, len(currencies))
		for _, currency := range currencies {
			snapshot, err := ensureAccount(ctx, tx, userID, currency, updatedAt)
			if err != nil {
				return err
			}
			snapshots = append(snapshots, snapshot)
		}
		return nil
	})
	return snapshots, err
}

func (s *AccountBatchStore) CreditDeposit(
	ctx context.Context,
	reference string,
	userID int64,
	currency string,
	amount account.Amount,
	createdAt int64,
) (account.BalanceSnapshot, error) {
	var snapshot account.BalanceSnapshot
	err := s.submit(ctx, func(ctx context.Context, tx *sqlx.Tx) error {
		var err error
		snapshot, err = creditDepositTx(
			ctx,
			tx,
			reference,
			userID,
			currency,
			amount,
			createdAt,
		)
		return err
	})
	return snapshot, err
}

func (s *AccountBatchStore) Balance(
	ctx context.Context,
	userID int64,
	currency string,
) (account.BalanceSnapshot, error) {
	var snapshot account.BalanceSnapshot
	err := s.submit(ctx, func(ctx context.Context, tx *sqlx.Tx) error {
		var err error
		snapshot, err = balance(ctx, tx, userID, currency)
		return err
	})
	return snapshot, err
}

func (s *AccountBatchStore) ListBalances(
	ctx context.Context,
	userID int64,
) ([]account.BalanceSnapshot, error) {
	var snapshots []account.BalanceSnapshot
	err := s.submit(ctx, func(ctx context.Context, tx *sqlx.Tx) error {
		var err error
		snapshots, err = listBalances(ctx, tx, userID)
		return err
	})
	return snapshots, err
}

func (s *AccountBatchStore) Reserve(
	ctx context.Context,
	reservationID string,
	userID int64,
	currency string,
	amount account.Amount,
	createdAt int64,
) error {
	return s.submit(ctx, func(ctx context.Context, tx *sqlx.Tx) error {
		return reserveTx(ctx, tx, reservationID, userID, currency, amount, createdAt)
	})
}

func (s *AccountBatchStore) ReleaseReservation(
	ctx context.Context,
	reservationID string,
	createdAt int64,
) (account.Amount, error) {
	var released account.Amount
	err := s.submit(ctx, func(ctx context.Context, tx *sqlx.Tx) error {
		var err error
		released, err = releaseReservationTx(ctx, tx, reservationID, createdAt)
		return err
	})
	return released, err
}

func (s *AccountBatchStore) SettleWithdrawal(
	ctx context.Context,
	reference string,
	reservationID string,
	createdAt int64,
) error {
	return s.submit(ctx, func(ctx context.Context, tx *sqlx.Tx) error {
		return settleWithdrawalTx(ctx, tx, reference, reservationID, createdAt)
	})
}

func (s *AccountBatchStore) ReleaseWithdrawal(
	ctx context.Context,
	reference string,
	reservationID string,
	createdAt int64,
) error {
	return s.submit(ctx, func(ctx context.Context, tx *sqlx.Tx) error {
		return releaseWithdrawalTx(ctx, tx, reference, reservationID, createdAt)
	})
}

func (s *AccountBatchStore) SettleReservation(
	ctx context.Context,
	reference string,
	reservationID string,
	toUserID int64,
	amount account.Amount,
	createdAt int64,
) error {
	return s.submit(ctx, func(ctx context.Context, tx *sqlx.Tx) error {
		return settleReservationTx(
			ctx,
			tx,
			reference,
			reservationID,
			toUserID,
			amount,
			createdAt,
		)
	})
}

func (s *AccountBatchStore) SettleTrade(
	ctx context.Context,
	settlement account.TradeSettlement,
	createdAt int64,
) error {
	return s.submit(ctx, func(ctx context.Context, tx *sqlx.Tx) error {
		return settleTradeTx(ctx, tx, settlement, createdAt)
	})
}

func (s *AccountBatchStore) SettleTrades(
	ctx context.Context,
	settlements []account.TradeSettlement,
	createdAt int64,
) error {
	if len(settlements) == 0 {
		return nil
	}
	return s.submit(ctx, func(ctx context.Context, tx *sqlx.Tx) error {
		for _, settlement := range settlements {
			if err := settleTradeTx(ctx, tx, settlement, createdAt); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *AccountBatchStore) Ledger(ctx context.Context) ([]account.LedgerEntry, error) {
	var entries []account.LedgerEntry
	err := s.submit(ctx, func(ctx context.Context, tx *sqlx.Tx) error {
		var err error
		entries, err = ledger(ctx, tx)
		return err
	})
	return entries, err
}

func (s *AccountBatchStore) AccountStats() account.RuntimeStats {
	return account.RuntimeStats{
		QueueDepth:         int64(s.queue.Len()),
		QueueCapacity:      int64(s.queue.Capacity()),
		QueuedTotal:        s.queuedTotal.Load(),
		CanceledTotal:      s.canceledTotal.Load(),
		RejectedTotal:      s.rejectedTotal.Load(),
		Batches:            s.batches.Load(),
		Commands:           s.commands.Load(),
		DomainErrors:       s.domainErrors.Load(),
		FailedBatches:      s.failedBatches.Load(),
		MaxBatch:           s.maxBatch.Load(),
		BatchDurationNS:    s.batchDurationNS.Load(),
		MaxBatchDurationNS: s.maxBatchDurationNS.Load(),
		LastBatchUnix:      s.lastBatchUnix.Load(),
	}
}

func (s *AccountBatchStore) Close() error {
	if s == nil {
		return nil
	}
	s.stateMu.Lock()
	if !s.closed {
		s.closed = true
		close(s.shutdown)
		s.queue.Notify()
	}
	s.stateMu.Unlock()
	<-s.done
	return nil
}

func (s *AccountBatchStore) submit(
	ctx context.Context,
	apply func(context.Context, *sqlx.Tx) error,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if apply == nil {
		return fmt.Errorf("mysql account batch store: command must not be nil")
	}

	request := &accountBatchRequest{
		ctx:   ctx,
		apply: apply,
		done:  make(chan error, 1),
	}
	if err := s.enqueue(ctx, request); err != nil {
		return err
	}
	select {
	case err := <-request.done:
		return err
	case <-ctx.Done():
		s.canceledTotal.Add(1)
		return ctx.Err()
	}
}

func (s *AccountBatchStore) enqueue(ctx context.Context, request *accountBatchRequest) error {
	s.stateMu.RLock()
	defer s.stateMu.RUnlock()
	if s.closed {
		return fmt.Errorf("mysql account batch store: closed")
	}

	for {
		if s.queue.TryEnqueue(request) {
			s.queuedTotal.Add(1)
			s.queue.Notify()
			return nil
		}
		s.rejectedTotal.Add(1)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.space:
		case <-s.shutdown:
			return fmt.Errorf("mysql account batch store: closed")
		}
	}
}

func (s *AccountBatchStore) run() {
	defer close(s.done)
	for {
		first := s.dequeue()
		if first == nil {
			if s.isClosed() {
				return
			}
			s.queue.Wait(nil)
			continue
		}

		batch := s.collect(first)
		started := time.Now()
		results := s.execute(context.Background(), batch)
		duration := uint64(time.Since(started))
		s.recordBatch(batch, results, duration)
		for i, request := range batch {
			err := error(nil)
			if i < len(results) {
				err = results[i]
			}
			request.done <- err
		}
	}
}

func (s *AccountBatchStore) collect(first *accountBatchRequest) []*accountBatchRequest {
	batch := make([]*accountBatchRequest, 0, s.options.MaxBatchSize)
	batch = append(batch, first)
	timer := time.NewTimer(s.options.MaxBatchDelay)
	defer timer.Stop()

	for len(batch) < s.options.MaxBatchSize {
		request, status := s.queue.TryDequeue()
		switch status {
		case mpsc.DequeueReady:
			s.signalSpace()
			batch = append(batch, request)
			continue
		case mpsc.DequeuePending:
			runtime.Gosched()
			continue
		}

		select {
		case <-timer.C:
			return batch
		default:
		}
		if !s.queue.Wait(timer.C) {
			return batch
		}
	}
	return batch
}

func (s *AccountBatchStore) dequeue() *accountBatchRequest {
	for {
		request, status := s.queue.TryDequeue()
		switch status {
		case mpsc.DequeueReady:
			s.signalSpace()
			return request
		case mpsc.DequeueEmpty:
			return nil
		case mpsc.DequeuePending:
			runtime.Gosched()
		}
	}
}

func (s *AccountBatchStore) signalSpace() {
	select {
	case s.space <- struct{}{}:
	default:
	}
}

func (s *AccountBatchStore) isClosed() bool {
	s.stateMu.RLock()
	defer s.stateMu.RUnlock()
	return s.closed
}

func (s *AccountBatchStore) recordBatch(
	requests []*accountBatchRequest,
	results []error,
	duration uint64,
) {
	failed := false
	for _, err := range results {
		if err == nil {
			continue
		}
		if errors.Is(err, context.Canceled) {
			continue
		}
		if account.IsDomainError(err) {
			s.domainErrors.Add(1)
			continue
		}
		failed = true
	}
	if failed {
		s.failedBatches.Add(1)
	} else {
		s.batches.Add(1)
		s.commands.Add(uint64(len(requests)))
	}
	atomicStoreMax(&s.maxBatch, uint64(len(requests)))
	s.batchDurationNS.Add(duration)
	atomicStoreMax(&s.maxBatchDurationNS, duration)
	s.lastBatchUnix.Store(time.Now().Unix())
}

func (s *AccountBatchStore) executeDatabaseBatch(
	_ context.Context,
	requests []*accountBatchRequest,
) []error {
	results := make([]error, len(requests))
	active := make([]int, 0, len(requests))
	for i, request := range requests {
		if request.ctx != nil {
			if err := request.ctx.Err(); err != nil {
				results[i] = err
				continue
			}
		}
		active = append(active, i)
	}
	if len(active) == 0 {
		return results
	}

	ctx, cancel := context.WithTimeout(context.Background(), s.options.TransactionTimeout)
	defer cancel()
	err := withTransaction(ctx, s.dao.db, func(tx *sqlx.Tx) error {
		for _, index := range active {
			request := requests[index]
			opCtx, opCancel := context.WithTimeout(
				context.WithoutCancel(request.ctx),
				s.options.TransactionTimeout,
			)
			err := request.apply(opCtx, tx)
			opCancel()
			results[index] = err
			if err != nil && !account.IsDomainError(err) {
				return err
			}
		}
		return nil
	})
	if err != nil {
		for _, index := range active {
			results[index] = err
		}
	}
	return results
}

func atomicStoreMax(target *atomic.Uint64, value uint64) {
	for {
		current := target.Load()
		if value <= current || target.CompareAndSwap(current, value) {
			return
		}
	}
}
