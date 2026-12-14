package mysqlstorage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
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
	defaultAccountBatchTimeout    = 30 * time.Second
	maxReservationsPerTransaction = 16
	maxBalanceRowsPerUpsert       = 2_000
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

type accountBatchApply func(context.Context, *sqlx.Tx) error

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

	enqueueMu sync.Mutex
	stateMu   sync.RWMutex
	closed    bool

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

// ReserveBatch pipelines ordered reservation chunks through the account
// single writer before waiting for any result. The writer may coalesce chunks
// into one or adjacent bounded transactions. Domain errors are isolated per
// request; an infrastructure error aborts its transaction and is returned for
// every request in that transaction not already marked with a domain error.
func (s *AccountBatchStore) ReserveBatch(
	ctx context.Context,
	requests []account.ReservationRequest,
	createdAt int64,
) []error {
	results := make([]error, len(requests))
	applies := make(
		[]accountBatchApply,
		0,
		(len(requests)+maxReservationsPerTransaction-1)/maxReservationsPerTransaction,
	)
	for start := 0; start < len(requests); start += maxReservationsPerTransaction {
		end := min(start+maxReservationsPerTransaction, len(requests))
		start, end := start, end
		applies = append(applies, func(opCtx context.Context, tx *sqlx.Tx) error {
			batchResults, err := reserveReservationsTx(
				opCtx,
				tx,
				requests[start:end],
				createdAt,
			)
			copy(results[start:end], batchResults)
			return err
		})
	}
	groupErrors := s.submitGroup(ctx, applies)
	for chunk, groupErr := range groupErrors {
		if groupErr == nil {
			continue
		}
		start := chunk * maxReservationsPerTransaction
		end := min(start+maxReservationsPerTransaction, len(results))
		for i := start; i < end; i++ {
			if results[i] == nil || !account.IsDomainError(results[i]) {
				results[i] = groupErr
			}
		}
	}
	return results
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

// ReleaseReservations releases ordered reservation IDs in bounded chunks so
// one caller cannot create an unbounded account transaction.
func (s *AccountBatchStore) ReleaseReservations(
	ctx context.Context,
	reservationIDs []string,
	createdAt int64,
) ([]account.Amount, []error) {
	amounts := make([]account.Amount, len(reservationIDs))
	errs := make([]error, len(reservationIDs))
	applies := make(
		[]accountBatchApply,
		0,
		(len(reservationIDs)+maxReservationsPerTransaction-1)/maxReservationsPerTransaction,
	)
	for start := 0; start < len(reservationIDs); start += maxReservationsPerTransaction {
		end := min(start+maxReservationsPerTransaction, len(reservationIDs))
		start, end := start, end
		applies = append(applies, func(opCtx context.Context, tx *sqlx.Tx) error {
			batchAmounts, batchErrs, err := releaseReservationsTx(
				opCtx,
				tx,
				reservationIDs[start:end],
				createdAt,
			)
			copy(amounts[start:end], batchAmounts)
			copy(errs[start:end], batchErrs)
			return err
		})
	}
	groupErrors := s.submitGroup(ctx, applies)
	for chunk, groupErr := range groupErrors {
		if groupErr == nil {
			continue
		}
		start := chunk * maxReservationsPerTransaction
		end := min(start+maxReservationsPerTransaction, len(errs))
		for i := start; i < end; i++ {
			if errs[i] == nil || !account.IsDomainError(errs[i]) {
				errs[i] = groupErr
			}
		}
	}
	return amounts, errs
}

func (s *AccountBatchStore) ApplyMutations(
	ctx context.Context,
	mutations []account.Mutation,
) []error {
	results := make([]error, len(mutations))
	if len(mutations) == 0 {
		return results
	}
	err := s.submit(ctx, func(opCtx context.Context, tx *sqlx.Tx) error {
		for i := 0; i < len(mutations); {
			mutation := mutations[i]
			switch mutation.Kind {
			case account.MutationReserveBatch:
				end := i + 1
				reservations := append([]account.ReservationRequest(nil), mutation.Reservations...)
				for end < len(mutations) &&
					mutations[end].Kind == account.MutationReserveBatch {
					reservations = append(reservations, mutations[end].Reservations...)
					end++
				}
				batchResults, err := reserveReservationsTx(
					opCtx,
					tx,
					reservations,
					mutation.CreatedAt,
				)
				if err != nil {
					return err
				}
				for _, result := range batchResults {
					if result != nil && !account.IsDomainError(result) {
						return result
					}
				}
				i = end
				continue
			case account.MutationReleaseReservation, account.MutationReleaseReservations:
				ids, spans, end := collectReleaseMutations(mutations, i)
				_, releaseResults, err := releaseReservationsTx(
					opCtx,
					tx,
					ids,
					mutation.CreatedAt,
				)
				if err != nil {
					return err
				}
				for _, result := range releaseResults {
					if result != nil && !account.IsDomainError(result) {
						return result
					}
				}
				for _, span := range spans {
					if !span.single {
						continue
					}
					for resultIndex := span.start; resultIndex < span.end; resultIndex++ {
						if releaseResults[resultIndex] != nil {
							results[span.mutationIndex] = releaseResults[resultIndex]
							break
						}
					}
				}
				i = end
				continue
			}
			if mutation.Kind != account.MutationSettleTrades {
				applyErr := applyAccountMutationTx(opCtx, tx, mutation)
				results[i] = applyErr
				if applyErr != nil && !account.IsDomainError(applyErr) {
					return applyErr
				}
				i++
				continue
			}

			savepoint := fmt.Sprintf("account_mutation_%d", i)
			if _, err := tx.ExecContext(opCtx, "SAVEPOINT "+savepoint); err != nil {
				return err
			}
			applyErr := applyAccountMutationTx(opCtx, tx, mutation)
			if applyErr != nil && account.IsDomainError(applyErr) {
				if _, err := tx.ExecContext(
					opCtx,
					"ROLLBACK TO SAVEPOINT "+savepoint,
				); err != nil {
					return err
				}
			}
			if _, err := tx.ExecContext(opCtx, "RELEASE SAVEPOINT "+savepoint); err != nil {
				return err
			}
			results[i] = applyErr
			if applyErr != nil && !account.IsDomainError(applyErr) {
				return applyErr
			}
			i++
		}
		return nil
	})
	if err != nil {
		for i := range results {
			if results[i] == nil || !account.IsDomainError(results[i]) {
				results[i] = err
			}
		}
	}
	return results
}

type releaseMutationSpan struct {
	mutationIndex int
	start         int
	end           int
	single        bool
}

func isReleaseMutation(kind account.MutationKind) bool {
	return kind == account.MutationReleaseReservation ||
		kind == account.MutationReleaseReservations
}

func collectReleaseMutations(
	mutations []account.Mutation,
	start int,
) ([]string, []releaseMutationSpan, int) {
	if start < 0 || start >= len(mutations) {
		return nil, nil, start
	}
	ids := make([]string, 0, 4)
	spans := make([]releaseMutationSpan, 0, 4)
	end := start
	for end < len(mutations) && isReleaseMutation(mutations[end].Kind) {
		current := mutations[end]
		idsStart := len(ids)
		switch current.Kind {
		case account.MutationReleaseReservation:
			ids = append(ids, current.ReservationID)
		case account.MutationReleaseReservations:
			ids = append(ids, current.ReleaseReservationIDs...)
		}
		spans = append(spans, releaseMutationSpan{
			mutationIndex: end,
			start:         idsStart,
			end:           len(ids),
			single:        current.Kind == account.MutationReleaseReservation,
		})
		end++
	}
	return ids, spans, end
}

func applyAccountMutationTx(
	ctx context.Context,
	tx *sqlx.Tx,
	mutation account.Mutation,
) error {
	switch mutation.Kind {
	case account.MutationEnsureAccount:
		_, err := ensureAccount(ctx, tx, mutation.UserID, mutation.Currency, mutation.UpdatedAt)
		return err
	case account.MutationEnsureAccounts:
		for _, currency := range mutation.Currencies {
			if _, err := ensureAccount(ctx, tx, mutation.UserID, currency, mutation.UpdatedAt); err != nil {
				return err
			}
		}
		return nil
	case account.MutationCreditDeposit:
		_, err := creditDepositTx(
			ctx,
			tx,
			mutation.Reference,
			mutation.UserID,
			mutation.Currency,
			mutation.Amount,
			mutation.CreatedAt,
		)
		return err
	case account.MutationReserve:
		return reserveTx(
			ctx,
			tx,
			mutation.ReservationID,
			mutation.UserID,
			mutation.Currency,
			mutation.Amount,
			mutation.CreatedAt,
		)
	case account.MutationReleaseReservation:
		_, err := releaseReservationTx(ctx, tx, mutation.ReservationID, mutation.CreatedAt)
		return err
	case account.MutationSettleWithdrawal:
		return settleWithdrawalTx(
			ctx,
			tx,
			mutation.Reference,
			mutation.ReservationID,
			mutation.CreatedAt,
		)
	case account.MutationReleaseWithdrawal:
		return releaseWithdrawalTx(
			ctx,
			tx,
			mutation.Reference,
			mutation.ReservationID,
			mutation.CreatedAt,
		)
	case account.MutationSettleReservation:
		return settleReservationTx(
			ctx,
			tx,
			mutation.Reference,
			mutation.ReservationID,
			mutation.ToUserID,
			mutation.Amount,
			mutation.CreatedAt,
		)
	case account.MutationSettleTrade:
		return settleTradeTx(ctx, tx, mutation.Settlement, mutation.CreatedAt)
	case account.MutationReserveBatch:
		results, err := reserveReservationsTx(
			ctx,
			tx,
			mutation.Reservations,
			mutation.CreatedAt,
		)
		if err != nil {
			return err
		}
		for _, result := range results {
			if result != nil && !account.IsDomainError(result) {
				return result
			}
		}
		return nil
	case account.MutationReleaseReservations:
		_, results, err := releaseReservationsTx(
			ctx,
			tx,
			mutation.ReleaseReservationIDs,
			mutation.CreatedAt,
		)
		if err != nil {
			return err
		}
		for _, result := range results {
			if result != nil && !account.IsDomainError(result) {
				return result
			}
		}
		return nil
	case account.MutationSettleTrades:
		for _, settlement := range mutation.Settlements {
			if err := settleTradeTx(ctx, tx, settlement, mutation.CreatedAt); err != nil {
				return err
			}
		}
		return nil
	default:
		return fmt.Errorf("mysql account batch store: unsupported mutation kind %d", mutation.Kind)
	}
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

func (s *AccountBatchStore) ProjectBalances(
	ctx context.Context,
	balances []account.BalanceSnapshot,
) error {
	if len(balances) == 0 {
		return nil
	}
	return s.submit(ctx, func(opCtx context.Context, tx *sqlx.Tx) error {
		return projectBalancesTx(opCtx, tx, balances)
	})
}

func projectBalancesTx(
	ctx context.Context,
	tx *sqlx.Tx,
	balances []account.BalanceSnapshot,
) error {
	normalized := normalizeBalanceSnapshots(balances)
	for start := 0; start < len(normalized); start += maxBalanceRowsPerUpsert {
		end := min(start+maxBalanceRowsPerUpsert, len(normalized))
		query, args := balanceUpsertStatement(normalized[start:end])
		if _, err := tx.ExecContext(ctx, query, args...); err != nil {
			return fmt.Errorf("project account balances: %w", err)
		}
	}
	return nil
}

func normalizeBalanceSnapshots(balances []account.BalanceSnapshot) []account.BalanceSnapshot {
	byKey := make(map[assetKey]account.BalanceSnapshot, len(balances))
	for _, balance := range balances {
		key := assetKey{userID: balance.UserID, currency: balance.Currency}
		existing, ok := byKey[key]
		if !ok || balance.UpdatedAt >= existing.UpdatedAt {
			byKey[key] = balance
		}
	}
	normalized := make([]account.BalanceSnapshot, 0, len(byKey))
	for _, balance := range byKey {
		normalized = append(normalized, balance)
	}
	sort.Slice(normalized, func(i, j int) bool {
		if normalized[i].UserID != normalized[j].UserID {
			return normalized[i].UserID < normalized[j].UserID
		}
		return normalized[i].Currency < normalized[j].Currency
	})
	return normalized
}

func balanceUpsertStatement(balances []account.BalanceSnapshot) (string, []any) {
	var query strings.Builder
	query.WriteString(`
		INSERT INTO user_assets (user_id, currency, available, frozen, updated_at)
		VALUES `)
	args := make([]any, 0, len(balances)*5)
	for i, balance := range balances {
		if i > 0 {
			query.WriteByte(',')
		}
		query.WriteString("(?,?,?,?,?)")
		args = append(
			args,
			balance.UserID,
			balance.Currency,
			balance.Available,
			balance.Frozen,
			balance.UpdatedAt,
		)
	}
	query.WriteString(`
		ON DUPLICATE KEY UPDATE
			available = VALUES(available),
			frozen = VALUES(frozen),
			updated_at = VALUES(updated_at)`)
	return query.String(), args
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
	return s.submitGroup(ctx, []accountBatchApply{apply})[0]
}

// submitGroup enqueues all sub-requests before waiting. The enqueue mutex
// keeps one caller's ordered chunks contiguous in the single-writer queue,
// while allowing the account writer to coalesce them with adjacent work.
func (s *AccountBatchStore) submitGroup(
	ctx context.Context,
	applies []accountBatchApply,
) []error {
	results := make([]error, len(applies))
	if len(applies) == 0 {
		return results
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		for i := range results {
			results[i] = err
		}
		return results
	}
	for i, apply := range applies {
		if apply == nil {
			err := fmt.Errorf("mysql account batch store: command must not be nil")
			for j := i; j < len(results); j++ {
				results[j] = err
			}
			return results
		}
	}

	requests := make([]*accountBatchRequest, len(applies))
	for i, apply := range applies {
		requests[i] = &accountBatchRequest{
			ctx:   ctx,
			apply: apply,
			done:  make(chan error, 1),
		}
	}

	s.enqueueMu.Lock()
	for i, request := range requests {
		if err := s.enqueue(ctx, request); err != nil {
			requests[i] = nil
			for j := i; j < len(results); j++ {
				results[j] = err
			}
			break
		}
	}
	s.enqueueMu.Unlock()

	for i, request := range requests {
		if request == nil || results[i] != nil {
			continue
		}
		select {
		case results[i] = <-request.done:
		case <-ctx.Done():
			results[i] = ctx.Err()
			s.canceledTotal.Add(1)
		}
	}
	return results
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
