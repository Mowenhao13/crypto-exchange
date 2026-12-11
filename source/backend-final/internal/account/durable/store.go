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
	defaultAccountSnapshotInterval       = 30 * time.Minute
	defaultAccountHistoryLimit           = 131_072
	defaultAccountProjectionDrain        = 30 * time.Second
	defaultAccountBalanceProjectionEvery = 100 * time.Millisecond
	unifiedCommandTimeRingSize           = 1 << 20
)

var (
	ErrClosed                  = errors.New("account durable: closed")
	ErrUnifiedMutationRequired = errors.New("account durable: unified command WAL submission required")
)

type Config struct {
	Directory                 string
	Projection                account.Store
	SnapshotInterval          time.Duration
	HistoryLimit              int
	ProjectionDrainTimeout    time.Duration
	BalanceProjectionInterval time.Duration
	LegacyWALOptions          wal.Options
}

// Store is the deterministic in-memory account state machine. It persists
// periodic snapshots and projects compact balances to MySQL. Commands are made
// durable by the unified Command WAL before BeginUnifiedTransaction is called.
type Store struct {
	config Config

	memory     *account.MemoryStore
	projection account.Store

	snapshotPath  string
	snapshotMu    sync.Mutex
	stop          chan struct{}
	projectorDone chan struct{}
	snapshotDone  chan struct{}
	ctx           context.Context
	cancel        context.CancelFunc

	stateMu sync.RWMutex
	closed  bool

	bootstrapMu     sync.Mutex
	bootstrapActive bool
	bootstrapSealed atomic.Bool

	unifiedMu         sync.Mutex
	unifiedOrderMu    sync.Mutex
	unifiedWaiters    map[uint64]chan struct{}
	unifiedWaiterPool sync.Pool
	unifiedActive     bool
	unifiedIndex      atomic.Uint64

	pipelineEnabled atomic.Bool
	pipelineBarrier sync.RWMutex
	pipelineActive  map[uint64]struct{}
	preparedIndex   uint64
	pipelineErrors  []error

	projectMu                  sync.Mutex
	projectedIndex             atomic.Uint64
	projectionBacklogSinceNano atomic.Int64
	unifiedCommandTimes        []int64
	snapshotCommand            atomic.Uint64

	changeVersion         atomic.Uint64
	snapshotChangeVersion atomic.Uint64
	domainErrors          atomic.Uint64
	projectionErrors      atomic.Uint64

	closeOnce sync.Once
	closeDone chan struct{}
	closeErr  error
}

func normalizeConfig(config Config) Config {
	if config.Directory == "" {
		config.Directory = filepath.Join("data", "account")
	}
	if config.SnapshotInterval <= 0 {
		config.SnapshotInterval = defaultAccountSnapshotInterval
	}
	if config.HistoryLimit <= 0 {
		config.HistoryLimit = defaultAccountHistoryLimit
	}
	if config.ProjectionDrainTimeout <= 0 {
		config.ProjectionDrainTimeout = defaultAccountProjectionDrain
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
	if config.Projection == nil {
		return errors.New("account durable: projection store is required")
	}
	if _, ok := config.Projection.(account.BalanceProjector); !ok {
		return errors.New("account durable: projection store must support compact balances")
	}
	if config.SnapshotInterval <= 0 ||
		config.ProjectionDrainTimeout <= 0 ||
		config.BalanceProjectionInterval <= 0 {
		return errors.New("account durable: intervals and timeouts must be positive")
	}
	return nil
}

func Open(config Config) (*Store, error) {
	config = normalizeConfig(config)
	if err := validateConfig(config); err != nil {
		return nil, err
	}

	memory := account.NewMemoryStore(account.MemoryStoreOptions{
		KeepLedger:   false,
		HistoryLimit: config.HistoryLimit,
	})
	snapshotPath := filepath.Join(config.Directory, "snapshot.gob")
	snapshot, hasSnapshot, err := loadSnapshot(snapshotPath)
	if err != nil {
		return nil, err
	}
	if hasSnapshot {
		if err := memory.RestoreState(snapshot.State); err != nil {
			return nil, err
		}
	}
	snapshot, err = migrateLegacyWAL(config, snapshot, hasSnapshot, memory, snapshotPath)
	if err != nil {
		return nil, err
	}
	if hasSnapshot && snapshot.Version != snapshotVersion {
		snapshot.Version = snapshotVersion
		if snapshot.ChangeVersion == 0 {
			snapshot.ChangeVersion = 1
		}
		if err := writeSnapshot(snapshotPath, snapshot); err != nil {
			return nil, fmt.Errorf("account durable: upgrade snapshot: %w", err)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	store := &Store{
		config:          config,
		memory:          memory,
		projection:      config.Projection,
		snapshotPath:    snapshotPath,
		stop:            make(chan struct{}),
		projectorDone:   make(chan struct{}),
		snapshotDone:    make(chan struct{}),
		ctx:             ctx,
		cancel:          cancel,
		bootstrapActive: true,
		closeDone:       make(chan struct{}),
	}
	store.unifiedWaiters = make(map[uint64]chan struct{})
	store.pipelineActive = make(map[uint64]struct{})
	store.unifiedCommandTimes = make([]int64, unifiedCommandTimeRingSize)
	store.unifiedWaiterPool.New = func() any {
		return make(chan struct{}, 1)
	}
	store.unifiedIndex.Store(snapshot.CommandIndex)
	store.snapshotCommand.Store(snapshot.CommandIndex)
	if snapshot.CommandIndex > 0 {
		store.projectionBacklogSinceNano.Store(time.Now().UnixNano())
	}
	store.changeVersion.Store(snapshot.ChangeVersion)
	store.snapshotChangeVersion.Store(snapshot.ChangeVersion)

	go store.runCompactProjector()
	go store.runSnapshotter()
	return store, nil
}

func migrateLegacyWAL(
	config Config,
	snapshot snapshotEnvelope,
	hasSnapshot bool,
	memory *account.MemoryStore,
	snapshotPath string,
) (snapshotEnvelope, error) {
	walDir := filepath.Join(config.Directory, "wal")
	if _, err := os.Stat(walDir); errors.Is(err, os.ErrNotExist) {
		return snapshot, nil
	} else if err != nil {
		return snapshotEnvelope{}, fmt.Errorf("account durable: inspect legacy WAL: %w", err)
	}

	journal, err := wal.Open(walDir, config.LegacyWALOptions)
	if err != nil {
		return snapshotEnvelope{}, fmt.Errorf("account durable: open legacy WAL: %w", err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = journal.Close()
		}
	}()

	baseIndex, err := journal.BaseIndex()
	if err != nil {
		return snapshotEnvelope{}, fmt.Errorf("account durable: read legacy WAL base: %w", err)
	}
	if baseIndex == 0 {
		baseIndex = 1
	}
	replayStart := baseIndex
	if hasSnapshot {
		if snapshot.WALIndex+1 < baseIndex {
			return snapshotEnvelope{}, fmt.Errorf(
				"account durable: snapshot index %d predates legacy WAL base %d",
				snapshot.WALIndex,
				baseIndex,
			)
		}
		if snapshot.WALIndex+1 > replayStart {
			replayStart = snapshot.WALIndex + 1
		}
	} else if baseIndex > 1 {
		return snapshotEnvelope{}, fmt.Errorf(
			"account durable: legacy WAL base %d has no matching snapshot",
			baseIndex,
		)
	}

	if err := journal.IterateFrom(replayStart, func(record wal.Record) error {
		op, err := decodeOperation(record.Data)
		if err != nil {
			return err
		}
		if _, err := op.applyMemory(context.Background(), memory); err != nil &&
			!account.IsDomainError(err) {
			return fmt.Errorf(
				"account durable: replay legacy operation %d: %w",
				record.Index,
				err,
			)
		}
		return nil
	}); err != nil {
		return snapshotEnvelope{}, fmt.Errorf("account durable: replay legacy WAL: %w", err)
	}
	lastIndex, err := journal.LastIndex()
	if err != nil {
		return snapshotEnvelope{}, fmt.Errorf("account durable: read legacy WAL tail: %w", err)
	}
	if err := journal.Close(); err != nil {
		return snapshotEnvelope{}, fmt.Errorf("account durable: close legacy WAL: %w", err)
	}
	closed = true

	snapshot.Version = snapshotVersion
	snapshot.WALIndex = lastIndex
	snapshot.State = memory.ExportState()
	if snapshot.ChangeVersion == 0 {
		snapshot.ChangeVersion = 1
	}
	if err := writeSnapshot(snapshotPath, snapshot); err != nil {
		return snapshotEnvelope{}, fmt.Errorf("account durable: write migration snapshot: %w", err)
	}
	migratedPath := nextLegacyWALPath(walDir)
	if err := os.Rename(walDir, migratedPath); err != nil {
		return snapshotEnvelope{}, fmt.Errorf("account durable: retire legacy WAL: %w", err)
	}
	if err := syncDirectory(filepath.Dir(walDir)); err != nil {
		return snapshotEnvelope{}, err
	}
	log.Printf(
		"account durable: migrated legacy account WAL through index %d to %s",
		lastIndex,
		migratedPath,
	)
	return snapshot, nil
}

func nextLegacyWALPath(path string) string {
	candidate := path + ".migrated"
	if _, err := os.Stat(candidate); errors.Is(err, os.ErrNotExist) {
		return candidate
	}
	for index := 1; ; index++ {
		candidate = fmt.Sprintf("%s.migrated.%d", path, index)
		if _, err := os.Stat(candidate); errors.Is(err, os.ErrNotExist) {
			return candidate
		}
	}
}

func (s *Store) EnsureAccount(
	ctx context.Context,
	userID int64,
	currency string,
	updatedAt int64,
) (account.BalanceSnapshot, error) {
	value, err := s.applyBootstrapMutation(ctx, account.Mutation{
		Kind:      account.MutationEnsureAccount,
		UserID:    userID,
		Currency:  currency,
		UpdatedAt: updatedAt,
	})
	if err != nil {
		return account.BalanceSnapshot{}, err
	}
	balance, _ := value.(account.BalanceSnapshot)
	return balance, nil
}

func (s *Store) EnsureAccounts(
	ctx context.Context,
	userID int64,
	currencies []string,
	updatedAt int64,
) ([]account.BalanceSnapshot, error) {
	value, err := s.applyBootstrapMutation(ctx, account.Mutation{
		Kind:       account.MutationEnsureAccounts,
		UserID:     userID,
		Currencies: append([]string(nil), currencies...),
		UpdatedAt:  updatedAt,
	})
	if err != nil {
		return nil, err
	}
	balances, _ := value.([]account.BalanceSnapshot)
	return balances, nil
}

func (s *Store) CreditDeposit(
	ctx context.Context,
	reference string,
	userID int64,
	currency string,
	amount account.Amount,
	createdAt int64,
) (account.BalanceSnapshot, error) {
	value, err := s.applyBootstrapMutation(ctx, account.Mutation{
		Kind:      account.MutationCreditDeposit,
		Reference: reference,
		UserID:    userID,
		Currency:  currency,
		Amount:    amount,
		CreatedAt: createdAt,
	})
	if err != nil {
		return account.BalanceSnapshot{}, err
	}
	balance, _ := value.(account.BalanceSnapshot)
	return balance, nil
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
	_, err := s.applyBootstrapMutation(ctx, account.Mutation{
		Kind:          account.MutationReserve,
		ReservationID: reservationID,
		UserID:        userID,
		Currency:      currency,
		Amount:        amount,
		CreatedAt:     createdAt,
	})
	return err
}

func (s *Store) ReleaseReservation(
	ctx context.Context,
	reservationID string,
	createdAt int64,
) (account.Amount, error) {
	value, err := s.applyBootstrapMutation(ctx, account.Mutation{
		Kind:          account.MutationReleaseReservation,
		ReservationID: reservationID,
		CreatedAt:     createdAt,
	})
	if err != nil {
		return 0, err
	}
	amount, _ := value.(account.Amount)
	return amount, nil
}

func (s *Store) SettleWithdrawal(
	ctx context.Context,
	reference string,
	reservationID string,
	createdAt int64,
) error {
	_, err := s.applyBootstrapMutation(ctx, account.Mutation{
		Kind:          account.MutationSettleWithdrawal,
		Reference:     reference,
		ReservationID: reservationID,
		CreatedAt:     createdAt,
	})
	return err
}

func (s *Store) ReleaseWithdrawal(
	ctx context.Context,
	reference string,
	reservationID string,
	createdAt int64,
) error {
	_, err := s.applyBootstrapMutation(ctx, account.Mutation{
		Kind:          account.MutationReleaseWithdrawal,
		Reference:     reference,
		ReservationID: reservationID,
		CreatedAt:     createdAt,
	})
	return err
}

func (s *Store) SettleReservation(
	ctx context.Context,
	reference string,
	reservationID string,
	toUserID int64,
	amount account.Amount,
	createdAt int64,
) error {
	_, err := s.applyBootstrapMutation(ctx, account.Mutation{
		Kind:          account.MutationSettleReservation,
		Reference:     reference,
		ReservationID: reservationID,
		ToUserID:      toUserID,
		Amount:        amount,
		CreatedAt:     createdAt,
	})
	return err
}

func (s *Store) SettleTrade(
	ctx context.Context,
	settlement account.TradeSettlement,
	createdAt int64,
) error {
	_, err := s.applyBootstrapMutation(ctx, account.Mutation{
		Kind:       account.MutationSettleTrade,
		Settlement: settlement,
		CreatedAt:  createdAt,
	})
	return err
}

func (s *Store) ReserveBatch(
	ctx context.Context,
	requests []account.ReservationRequest,
	createdAt int64,
) []error {
	value, err := s.applyBootstrapMutation(ctx, account.Mutation{
		Kind:         account.MutationReserveBatch,
		Reservations: append([]account.ReservationRequest(nil), requests...),
		CreatedAt:    createdAt,
	})
	if err != nil {
		results := make([]error, len(requests))
		for i := range results {
			results[i] = err
		}
		return results
	}
	results, _ := value.(batchErrors)
	if len(results) != len(requests) {
		results = make([]error, len(requests))
		for i := range results {
			results[i] = errors.New("account durable: missing batch reservation result")
		}
	}
	return results
}

func (s *Store) ReleaseReservations(
	ctx context.Context,
	reservationIDs []string,
	createdAt int64,
) ([]account.Amount, []error) {
	value, err := s.applyBootstrapMutation(ctx, account.Mutation{
		Kind:                  account.MutationReleaseReservations,
		ReleaseReservationIDs: append([]string(nil), reservationIDs...),
		CreatedAt:             createdAt,
	})
	if err != nil {
		amounts := make([]account.Amount, len(reservationIDs))
		errs := make([]error, len(reservationIDs))
		for i := range errs {
			errs[i] = err
		}
		return amounts, errs
	}
	released, _ := value.(releaseBatchResult)
	if len(released.Amounts) != len(reservationIDs) ||
		len(released.Errors) != len(reservationIDs) {
		amounts := make([]account.Amount, len(reservationIDs))
		errs := make([]error, len(reservationIDs))
		for i := range errs {
			errs[i] = errors.New("account durable: missing batch release result")
		}
		return amounts, errs
	}
	return released.Amounts, released.Errors
}

func (s *Store) SettleTrades(
	ctx context.Context,
	settlements []account.TradeSettlement,
	createdAt int64,
) error {
	_, err := s.applyBootstrapMutation(ctx, account.Mutation{
		Kind:        account.MutationSettleTrades,
		Settlements: append([]account.TradeSettlement(nil), settlements...),
		CreatedAt:   createdAt,
	})
	return err
}

func (s *Store) applyBootstrapMutation(
	ctx context.Context,
	mutation account.Mutation,
) (any, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.bootstrapMu.Lock()
	defer s.bootstrapMu.Unlock()
	if !s.bootstrapActive {
		return nil, ErrUnifiedMutationRequired
	}
	s.unifiedMu.Lock()
	defer s.unifiedMu.Unlock()
	mutation.Version = account.MutationVersion
	value, err := operation(mutation).applyMemory(ctx, s.memory)
	s.recordDomainResult(value, err)
	if err == nil {
		s.changeVersion.Add(1)
	}
	return value, err
}

func (s *Store) Ledger(ctx context.Context) ([]account.LedgerEntry, error) {
	if err := s.projectCompactBalances(ctx, true); err != nil {
		return nil, err
	}
	return s.projection.Ledger(ctx)
}

func (s *Store) AccountStats() account.RuntimeStats {
	unified := s.unifiedIndex.Load()
	projected := s.projectedIndex.Load()
	lag := uint64(0)
	lagSeconds := float64(0)
	if unified > projected {
		lag = unified - projected
		lagSeconds = s.projectionLagSeconds(unified, projected)
	}
	return account.RuntimeStats{
		DurableIndex:         unified,
		ProjectionIndex:      projected,
		ProjectionLag:        lag,
		ProjectionLagSeconds: lagSeconds,
		SnapshotIndex:        s.snapshotCommand.Load(),
		UnifiedCommandIndex:  unified,
		ProjectionErrors:     s.projectionErrors.Load(),
		DomainErrors:         s.domainErrors.Load(),
	}
}

func (s *Store) projectionLagSeconds(unified, projected uint64) float64 {
	if unified <= projected {
		return 0
	}
	s.unifiedOrderMu.Lock()
	if len(s.unifiedCommandTimes) > 0 {
		oldest := projected + 1
		size := uint64(len(s.unifiedCommandTimes))
		if oldest <= unified && unified-oldest < size {
			if since := s.unifiedCommandTimes[oldest%size]; since > 0 {
				s.unifiedOrderMu.Unlock()
				seconds := time.Since(time.Unix(0, since)).Seconds()
				if seconds < 0 {
					return 0
				}
				return seconds
			}
		}
	}
	s.unifiedOrderMu.Unlock()
	if since := s.projectionBacklogSinceNano.Load(); since > 0 {
		seconds := time.Since(time.Unix(0, since)).Seconds()
		if seconds < 0 {
			return 0
		}
		return seconds
	}
	return 0
}

func (s *Store) CaptureSnapshot(ctx context.Context) error {
	return s.captureAndPublishSnapshot(ctx)
}

func (s *Store) SealBootstrap() error {
	if s.bootstrapSealed.Load() {
		return nil
	}
	s.bootstrapMu.Lock()
	if s.bootstrapActive {
		s.bootstrapActive = false
		s.bootstrapSealed.Store(true)
	}
	s.bootstrapMu.Unlock()
	return nil
}

func (s *Store) EnablePipelinedTransactions() {
	if s.pipelineEnabled.Load() {
		return
	}
	s.unifiedOrderMu.Lock()
	s.preparedIndex = s.unifiedIndex.Load()
	s.pipelineActive = make(map[uint64]struct{})
	s.pipelineEnabled.Store(true)
	s.unifiedOrderMu.Unlock()
}

func (s *Store) BeginPipelinedTransaction(commandIndex uint64) error {
	if !s.pipelineEnabled.Load() {
		return errors.New("account durable: pipelined transactions are not enabled")
	}
	s.stateMu.RLock()
	closed := s.closed
	s.stateMu.RUnlock()
	if closed {
		return ErrClosed
	}
	s.unifiedOrderMu.Lock()
	defer s.unifiedOrderMu.Unlock()
	if _, active := s.pipelineActive[commandIndex]; active {
		return nil
	}
	if commandIndex != s.preparedIndex+1 {
		return fmt.Errorf(
			"account durable: pipelined command index %d is not after prepared index %d",
			commandIndex,
			s.preparedIndex,
		)
	}
	s.pipelineBarrier.RLock()
	s.pipelineActive[commandIndex] = struct{}{}
	s.preparedIndex = commandIndex
	return nil
}

func (s *Store) BeginPipelinedTransactions(commandIndexes []uint64) error {
	if !s.pipelineEnabled.Load() {
		return errors.New("account durable: pipelined transactions are not enabled")
	}
	if len(commandIndexes) == 0 {
		return nil
	}
	s.stateMu.RLock()
	closed := s.closed
	s.stateMu.RUnlock()
	if closed {
		return ErrClosed
	}

	s.unifiedOrderMu.Lock()
	expected := s.preparedIndex
	for _, commandIndex := range commandIndexes {
		if _, active := s.pipelineActive[commandIndex]; active {
			continue
		}
		if commandIndex != expected+1 {
			s.unifiedOrderMu.Unlock()
			return fmt.Errorf(
				"account durable: pipelined command index %d is not after prepared index %d",
				commandIndex,
				expected,
			)
		}
		expected = commandIndex
	}
	for _, commandIndex := range commandIndexes {
		if _, active := s.pipelineActive[commandIndex]; active {
			continue
		}
		s.pipelineBarrier.RLock()
		s.pipelineActive[commandIndex] = struct{}{}
		s.preparedIndex = commandIndex
	}
	s.unifiedOrderMu.Unlock()
	return nil
}

func (s *Store) ApplyPipelinedMutation(
	ctx context.Context,
	commandIndex uint64,
	mutation account.Mutation,
) error {
	if !s.pipelineEnabled.Load() {
		return errors.New("account durable: pipelined transactions are not enabled")
	}
	s.unifiedOrderMu.Lock()
	_, active := s.pipelineActive[commandIndex]
	s.unifiedOrderMu.Unlock()
	if !active {
		return fmt.Errorf("account durable: pipelined transaction %d is not active", commandIndex)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	// Pipelined mutations are serialized by the single WAL apply
	// coordinator. The snapshot barrier prevents snapshots from observing this
	// transition, so the per-mutation unified lock is unnecessary here.
	changed, err := s.applyUnifiedMutation(ctx, mutation)
	if changed {
		s.changeVersion.Add(1)
	}
	return err
}

func (s *Store) ApplyPipelinedMutations(
	ctx context.Context,
	mutations []account.Mutation,
) []error {
	if !s.pipelineEnabled.Load() {
		err := errors.New("account durable: pipelined transactions are not enabled")
		results := make([]error, len(mutations))
		for i := range results {
			results[i] = err
		}
		return results
	}
	if ctx == nil {
		ctx = context.Background()
	}
	results := s.memory.ApplyMutationBatchInto(ctx, mutations, s.pipelineErrors)
	s.pipelineErrors = results
	changed := false
	for _, err := range results {
		if err == nil {
			changed = true
		}
	}
	if changed {
		s.changeVersion.Add(1)
	}
	return results
}

func (s *Store) FinishPipelinedTransaction(commandIndex uint64) error {
	if !s.pipelineEnabled.Load() {
		return errors.New("account durable: pipelined transactions are not enabled")
	}
	s.unifiedOrderMu.Lock()
	if _, active := s.pipelineActive[commandIndex]; !active {
		s.unifiedOrderMu.Unlock()
		return fmt.Errorf("account durable: pipelined transaction %d is not active", commandIndex)
	}
	current := s.unifiedIndex.Load()
	if commandIndex != current+1 {
		s.unifiedOrderMu.Unlock()
		return fmt.Errorf(
			"account durable: finish pipelined command index %d after %d",
			commandIndex,
			current,
		)
	}
	finishedAt := time.Now().UnixNano()
	if s.projectedIndex.Load() >= current {
		s.projectionBacklogSinceNano.Store(finishedAt)
	}
	if len(s.unifiedCommandTimes) > 0 {
		s.unifiedCommandTimes[commandIndex%uint64(len(s.unifiedCommandTimes))] = finishedAt
	}
	s.unifiedIndex.Store(commandIndex)
	s.changeVersion.Add(1)
	delete(s.pipelineActive, commandIndex)
	s.unifiedOrderMu.Unlock()
	s.pipelineBarrier.RUnlock()
	return nil
}

func (s *Store) FinishPipelinedTransactions(commandIndexes []uint64) error {
	if !s.pipelineEnabled.Load() {
		return errors.New("account durable: pipelined transactions are not enabled")
	}
	if len(commandIndexes) == 0 {
		return nil
	}
	s.unifiedOrderMu.Lock()
	finished := 0
	var result error
	for _, commandIndex := range commandIndexes {
		if _, active := s.pipelineActive[commandIndex]; !active {
			result = fmt.Errorf("account durable: pipelined transaction %d is not active", commandIndex)
			break
		}
		current := s.unifiedIndex.Load()
		if commandIndex != current+1 {
			result = fmt.Errorf(
				"account durable: finish pipelined command index %d after %d",
				commandIndex,
				current,
			)
			break
		}
		finishedAt := time.Now().UnixNano()
		if s.projectedIndex.Load() >= current {
			s.projectionBacklogSinceNano.Store(finishedAt)
		}
		if len(s.unifiedCommandTimes) > 0 {
			s.unifiedCommandTimes[commandIndex%uint64(len(s.unifiedCommandTimes))] = finishedAt
		}
		s.unifiedIndex.Store(commandIndex)
		s.changeVersion.Add(1)
		delete(s.pipelineActive, commandIndex)
		finished++
	}
	s.unifiedOrderMu.Unlock()
	for i := 0; i < finished; i++ {
		s.pipelineBarrier.RUnlock()
	}
	return result
}

func (s *Store) AbortPipelinedTransaction(commandIndex uint64) {
	s.unifiedOrderMu.Lock()
	if _, active := s.pipelineActive[commandIndex]; active {
		delete(s.pipelineActive, commandIndex)
		s.unifiedOrderMu.Unlock()
		s.pipelineBarrier.RUnlock()
		return
	}
	s.unifiedOrderMu.Unlock()
}

func (s *Store) PreparedCommandIndex() uint64 {
	s.unifiedOrderMu.Lock()
	prepared := s.preparedIndex
	s.unifiedOrderMu.Unlock()
	return prepared
}

func (s *Store) BeginUnifiedTransaction(commandIndex uint64) error {
	if s.pipelineEnabled.Load() {
		return errors.New("account durable: pipelined transactions are enabled")
	}
	if err := s.SealBootstrap(); err != nil {
		return err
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
		waiter := s.unifiedWaiters[commandIndex]
		if waiter == nil {
			waiter = s.acquireUnifiedWaiter()
			s.unifiedWaiters[commandIndex] = waiter
		}
		s.unifiedOrderMu.Unlock()
		select {
		case <-waiter:
			s.releaseUnifiedWaiter(waiter)
		case <-s.ctx.Done():
			s.unifiedOrderMu.Lock()
			if current := s.unifiedWaiters[commandIndex]; current == waiter {
				delete(s.unifiedWaiters, commandIndex)
			}
			s.unifiedOrderMu.Unlock()
			s.releaseUnifiedWaiter(waiter)
			return ErrClosed
		}
		s.unifiedOrderMu.Lock()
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

func (s *Store) acquireUnifiedWaiter() chan struct{} {
	waiter := s.unifiedWaiterPool.Get().(chan struct{})
	select {
	case <-waiter:
	default:
	}
	return waiter
}

func (s *Store) releaseUnifiedWaiter(waiter chan struct{}) {
	if waiter == nil {
		return
	}
	select {
	case <-waiter:
	default:
	}
	s.unifiedWaiterPool.Put(waiter)
}

func (s *Store) wakeUnifiedWaiterLocked(commandIndex uint64) {
	waiter := s.unifiedWaiters[commandIndex]
	if waiter == nil {
		return
	}
	delete(s.unifiedWaiters, commandIndex)
	select {
	case waiter <- struct{}{}:
	default:
	}
}

func (s *Store) wakeAllUnifiedWaitersLocked() {
	for commandIndex, waiter := range s.unifiedWaiters {
		delete(s.unifiedWaiters, commandIndex)
		select {
		case waiter <- struct{}{}:
		default:
		}
	}
}

func (s *Store) ApplyUnifiedMutation(
	ctx context.Context,
	mutation account.Mutation,
) error {
	if s.pipelineEnabled.Load() {
		return errors.New("account durable: pipelined transactions are enabled")
	}
	if !s.unifiedActive {
		return errors.New("account durable: unified transaction is not active")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	changed, err := s.applyUnifiedMutation(ctx, mutation)
	if changed {
		s.changeVersion.Add(1)
	}
	return err
}

func (s *Store) ApplyUnifiedMutations(
	ctx context.Context,
	mutations []account.Mutation,
) []error {
	results := make([]error, len(mutations))
	if s.pipelineEnabled.Load() {
		err := errors.New("account durable: pipelined transactions are enabled")
		for i := range results {
			results[i] = err
		}
		return results
	}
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
	changed := false
	for i, mutation := range mutations {
		mutationChanged, err := s.applyUnifiedMutation(ctx, mutation)
		changed = changed || mutationChanged
		results[i] = err
	}
	if changed {
		s.changeVersion.Add(1)
	}
	return results
}

func (s *Store) applyUnifiedMutation(
	ctx context.Context,
	mutation account.Mutation,
) (bool, error) {
	value, err := operation(mutation).applyMemory(ctx, s.memory)
	s.recordDomainResult(value, err)
	return err == nil, err
}

func (s *Store) FinishUnifiedTransaction(commandIndex uint64) error {
	if s.pipelineEnabled.Load() {
		return errors.New("account durable: pipelined transactions are enabled")
	}
	if !s.unifiedActive {
		return errors.New("account durable: unified transaction is not active")
	}
	s.unifiedOrderMu.Lock()
	current := s.unifiedIndex.Load()
	if commandIndex != current+1 {
		s.wakeAllUnifiedWaitersLocked()
		s.unifiedOrderMu.Unlock()
		s.unifiedActive = false
		s.unifiedMu.Unlock()
		return fmt.Errorf(
			"account durable: finish unified command index %d after %d",
			commandIndex,
			current,
		)
	}
	finishedAt := time.Now().UnixNano()
	if s.projectedIndex.Load() >= current {
		s.projectionBacklogSinceNano.Store(finishedAt)
	}
	if len(s.unifiedCommandTimes) > 0 {
		s.unifiedCommandTimes[commandIndex%uint64(len(s.unifiedCommandTimes))] = finishedAt
	}
	s.unifiedIndex.Store(commandIndex)
	s.changeVersion.Add(1)
	s.wakeUnifiedWaiterLocked(commandIndex + 1)
	s.unifiedOrderMu.Unlock()
	s.unifiedActive = false
	s.unifiedMu.Unlock()
	return nil
}

func (s *Store) AbortUnifiedTransaction() {
	if s.pipelineEnabled.Load() {
		return
	}
	if !s.unifiedActive {
		return
	}
	s.unifiedActive = false
	s.unifiedMu.Unlock()
	s.unifiedOrderMu.Lock()
	s.wakeAllUnifiedWaitersLocked()
	s.unifiedOrderMu.Unlock()
}

func (s *Store) UnifiedCommandIndex() uint64 {
	return s.unifiedIndex.Load()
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

func (s *Store) runCompactProjector() {
	defer close(s.projectorDone)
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
			if err := s.projectCompactBalances(s.ctx, false); err != nil &&
				s.ctx.Err() == nil {
				s.projectionErrors.Add(1)
				log.Printf("account durable: compact balance projection failed: %v", err)
			}
		}
	}
}

func (s *Store) projectCompactBalances(ctx context.Context, all bool) error {
	if ctx == nil {
		ctx = context.Background()
	}
	s.projectMu.Lock()
	defer s.projectMu.Unlock()

	projector, ok := s.projection.(account.BalanceProjector)
	if !ok {
		return errors.New("account durable: projection does not support compact balances")
	}
	s.unifiedMu.Lock()
	commandIndex := s.unifiedIndex.Load()
	var (
		balances []account.BalanceSnapshot
		version  uint64
		batch    *account.BalanceChangeBatch
	)
	if all {
		balances, version = s.memory.AllBalances()
	} else {
		batch = s.memory.TakeChangedBalances()
	}
	s.unifiedMu.Unlock()
	if batch != nil {
		balances = batch.Snapshots()
		version = batch.Version()
	}

	if len(balances) > 0 {
		projectCtx, cancel := context.WithTimeout(ctx, s.config.ProjectionDrainTimeout)
		err := projector.ProjectBalances(projectCtx, balances)
		cancel()
		if err != nil {
			return err
		}
		if batch != nil {
			batch.Ack()
		} else {
			s.memory.AckChangedBalances(version)
		}
	}
	if commandIndex > s.projectedIndex.Load() {
		s.projectedIndex.Store(commandIndex)
	}
	if commandIndex >= s.unifiedIndex.Load() {
		s.projectionBacklogSinceNano.Store(0)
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
				s.config.ProjectionDrainTimeout,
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
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// The sharded snapshotter and the account-local ticker both publish the
	// same snapshot path. Serialize the complete capture/write/publish cycle so
	// one publisher cannot rename the other publisher's temporary file.
	s.snapshotMu.Lock()
	defer s.snapshotMu.Unlock()
	if s.pipelineEnabled.Load() {
		s.pipelineBarrier.Lock()
		defer s.pipelineBarrier.Unlock()
	}

	s.unifiedMu.Lock()
	snapshot := snapshotEnvelope{
		Version:       snapshotVersion,
		CommandIndex:  s.unifiedIndex.Load(),
		ChangeVersion: s.changeVersion.Load(),
		State:         s.memory.ExportState(),
	}
	s.unifiedMu.Unlock()

	if snapshot.CommandIndex <= s.snapshotCommand.Load() &&
		snapshot.ChangeVersion <= s.snapshotChangeVersion.Load() {
		return nil
	}
	if err := writeSnapshot(s.snapshotPath, snapshot); err != nil {
		return err
	}
	s.snapshotCommand.Store(snapshot.CommandIndex)
	s.snapshotChangeVersion.Store(snapshot.ChangeVersion)
	return nil
}

func (s *Store) Close() error {
	if s == nil {
		return nil
	}
	s.closeOnce.Do(func() {
		s.closeErr = s.close()
		close(s.closeDone)
	})
	<-s.closeDone
	return s.closeErr
}

func (s *Store) close() error {
	s.stateMu.Lock()
	if s.closed {
		s.stateMu.Unlock()
		return nil
	}
	s.closed = true
	close(s.stop)
	s.stateMu.Unlock()

	s.unifiedOrderMu.Lock()
	s.wakeAllUnifiedWaitersLocked()
	if s.pipelineEnabled.Load() {
		for commandIndex := range s.pipelineActive {
			delete(s.pipelineActive, commandIndex)
			s.pipelineBarrier.RUnlock()
		}
	}
	s.unifiedOrderMu.Unlock()
	<-s.snapshotDone

	if err := s.captureAndPublishSnapshot(context.Background()); err != nil {
		s.cancel()
		<-s.projectorDone
		return fmt.Errorf("account durable: write final snapshot: %w", err)
	}
	ctx, cancel := context.WithTimeout(
		context.Background(),
		s.config.ProjectionDrainTimeout,
	)
	projectionErr := s.projectCompactBalances(ctx, true)
	cancel()
	s.cancel()
	<-s.projectorDone
	if projectionErr != nil {
		return fmt.Errorf("account durable: drain balance projection: %w", projectionErr)
	}
	return nil
}
