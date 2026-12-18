package account

import (
	"context"
	"errors"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type accountKey struct {
	userID   int64
	currency string
}

type reservationState struct {
	userID    int64
	currency  string
	amount    Amount
	remaining Amount
}

type settlementKey struct {
	reference     string
	reservationID string
}

type settlementState struct {
	toUserID int64
	currency string
	amount   Amount
}

type tradeSettlementState struct {
	settlement TradeSettlement
}

type accountOperationState struct {
	kind          string
	reservationID string
	userID        int64
	currency      string
	amount        Amount
}

// MemoryStore is the deterministic baseline used by unit tests and local demos.
type MemoryStore struct {
	mu                sync.RWMutex
	keepLedger        bool
	accounts          map[accountKey]*Balance
	reservations      map[string]reservationState
	orderReservations map[uint64]reservationState
	settlements       map[settlementKey]settlementState
	tradeSettlements  map[string]tradeSettlementState
	operations        map[string]accountOperationState
	dirtyBalances     map[accountKey]uint64
	spareBalances     map[accountKey]uint64
	inflightChanges   *BalanceChangeBatch
	dirtyVersion      uint64
	ledger            []LedgerEntry
	nextLedgerID      int64

	historyLimit         int
	settlementOrder      boundedKeyQueue[settlementKey]
	tradeSettlementOrder boundedKeyQueue[string]
	operationOrder       boundedKeyQueue[string]

	unifiedTxMu    sync.Mutex
	unifiedOrderMu sync.Mutex
	unifiedCond    *sync.Cond
	unifiedActive  bool
	unifiedIndex   atomic.Uint64
}

type MemoryStoreOptions struct {
	KeepLedger   bool
	HistoryLimit int
}

func NewMemoryStore(options ...MemoryStoreOptions) *MemoryStore {
	keepLedger := true
	historyLimit := defaultAccountHistoryLimit
	if len(options) > 0 {
		keepLedger = options[0].KeepLedger
		if options[0].HistoryLimit != 0 {
			historyLimit = options[0].HistoryLimit
		}
	}
	store := &MemoryStore{
		keepLedger:        keepLedger,
		historyLimit:      historyLimit,
		accounts:          make(map[accountKey]*Balance),
		reservations:      make(map[string]reservationState),
		orderReservations: make(map[uint64]reservationState),
		settlements:       make(map[settlementKey]settlementState),
		tradeSettlements:  make(map[string]tradeSettlementState),
		operations:        make(map[string]accountOperationState),
		dirtyBalances:     make(map[accountKey]uint64),
		spareBalances:     make(map[accountKey]uint64),
	}
	store.unifiedCond = sync.NewCond(&store.unifiedOrderMu)
	return store
}

func parseOrderReservationID(reservationID string) (uint64, bool) {
	const prefix = "order:"
	if !strings.HasPrefix(reservationID, prefix) {
		return 0, false
	}
	value, err := strconv.ParseUint(reservationID[len(prefix):], 10, 64)
	if err != nil || value == 0 {
		return 0, false
	}
	return value, true
}

func formatOrderReservationID(orderID uint64) string {
	if orderID == 0 {
		return ""
	}
	return "order:" + strconv.FormatUint(orderID, 10)
}

func (s *MemoryStore) reservationLocked(id string) (reservationState, bool) {
	orderID, _ := parseOrderReservationID(id)
	return s.reservationRefLocked(id, orderID)
}

func (s *MemoryStore) reservationRefLocked(id string, orderID uint64) (reservationState, bool) {
	if orderID != 0 {
		reservation, found := s.orderReservations[orderID]
		return reservation, found
	}
	reservation, found := s.reservations[id]
	return reservation, found
}

func (s *MemoryStore) setReservationLocked(id string, reservation reservationState) {
	orderID, _ := parseOrderReservationID(id)
	s.setReservationRefLocked(id, orderID, reservation)
}

func (s *MemoryStore) setReservationRefLocked(id string, orderID uint64, reservation reservationState) {
	if orderID != 0 {
		s.orderReservations[orderID] = reservation
		return
	}
	s.reservations[id] = reservation
}

func (s *MemoryStore) deleteReservationLocked(id string) {
	orderID, _ := parseOrderReservationID(id)
	s.deleteReservationRefLocked(id, orderID)
}

func (s *MemoryStore) deleteReservationRefLocked(id string, orderID uint64) {
	if orderID != 0 {
		delete(s.orderReservations, orderID)
		return
	}
	delete(s.reservations, id)
}

func (s *MemoryStore) markBalanceLocked(key accountKey) {
	s.dirtyVersion++
	s.dirtyBalances[key] = s.dirtyVersion
}

// BalanceChangeBatch is one acknowledged-on-success dirty balance snapshot.
// Snapshots are built outside the account transaction lock so matching never
// waits for map iteration or sorting in the compact projector.
type BalanceChangeBatch struct {
	mu        sync.Mutex
	store     *MemoryStore
	changes   map[accountKey]uint64
	version   uint64
	snapshots []BalanceSnapshot
	built     bool
	acked     bool
}

// ChangedBalances returns a deterministic snapshot of balances changed since
// the last acknowledgement. The dirty map is swapped in O(1); snapshot building
// and sorting happen after the swap and do not hold the unified transaction
// lock in durable.Store.
func (s *MemoryStore) ChangedBalances() ([]BalanceSnapshot, uint64) {
	batch := s.TakeChangedBalances()
	return batch.Snapshots(), batch.Version()
}

// TakeChangedBalances claims the current dirty map synchronously. If a prior
// batch has not been acknowledged, the same in-flight batch is returned so a
// failed projector retry cannot lose changes.
func (s *MemoryStore) TakeChangedBalances() *BalanceChangeBatch {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.inflightChanges != nil {
		return s.inflightChanges
	}
	batch := &BalanceChangeBatch{
		store:   s,
		version: s.dirtyVersion,
	}
	if len(s.dirtyBalances) == 0 {
		return batch
	}
	batch.changes = s.dirtyBalances
	s.dirtyBalances = s.spareBalances
	if s.dirtyBalances == nil {
		s.dirtyBalances = make(map[accountKey]uint64)
	}
	s.spareBalances = nil
	s.inflightChanges = batch
	return batch
}

func (b *BalanceChangeBatch) Version() uint64 {
	if b == nil {
		return 0
	}
	return b.version
}

func (b *BalanceChangeBatch) Snapshots() []BalanceSnapshot {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.built {
		return b.snapshots
	}
	if b.acked || len(b.changes) == 0 {
		b.built = true
		return nil
	}
	b.store.mu.RLock()
	balances := make([]BalanceSnapshot, 0, len(b.changes))
	for key := range b.changes {
		if balance := b.store.accounts[key]; balance != nil {
			balances = append(balances, balance.Snapshot())
		}
	}
	b.store.mu.RUnlock()
	sortBalances(balances)
	b.snapshots = balances
	b.built = true
	return balances
}

// Ack releases the claimed batch. Changes accumulated in the other buffer stay
// in place for the next projection cycle.
func (b *BalanceChangeBatch) Ack() {
	if b == nil {
		return
	}
	b.mu.Lock()
	if b.acked {
		b.mu.Unlock()
		return
	}
	b.acked = true
	changes := b.changes
	b.changes = nil
	b.mu.Unlock()
	if changes == nil {
		return
	}
	clear(changes)
	b.store.mu.Lock()
	if b.store.inflightChanges == b {
		b.store.inflightChanges = nil
	}
	if b.store.spareBalances == nil {
		b.store.spareBalances = changes
	}
	b.store.mu.Unlock()
}

func (s *MemoryStore) AllBalances() ([]BalanceSnapshot, uint64) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	version := s.dirtyVersion
	balances := make([]BalanceSnapshot, 0, len(s.accounts))
	for _, balance := range s.accounts {
		balances = append(balances, balance.Snapshot())
	}
	sortBalances(balances)
	return balances, version
}

func (s *MemoryStore) AckChangedBalances(version uint64) {
	s.mu.Lock()
	batch := s.inflightChanges
	s.mu.Unlock()
	if batch != nil && batch.version <= version {
		batch.Ack()
	}
	s.mu.Lock()
	for key, changedAt := range s.dirtyBalances {
		if changedAt <= version {
			delete(s.dirtyBalances, key)
		}
	}
	s.mu.Unlock()
}

func sortBalances(balances []BalanceSnapshot) {
	sort.Slice(balances, func(i, j int) bool {
		if balances[i].UserID != balances[j].UserID {
			return balances[i].UserID < balances[j].UserID
		}
		return balances[i].Currency < balances[j].Currency
	})
}

func (s *MemoryStore) EnsureAccount(ctx context.Context, userID int64, currency string, updatedAt int64) (BalanceSnapshot, error) {
	if err := contextError(ctx); err != nil {
		return BalanceSnapshot{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	key := accountKey{userID: userID, currency: currency}
	if balance, ok := s.accounts[key]; ok {
		return balance.Snapshot(), nil
	}
	balance := NewBalance(userID, currency)
	balance.updatedAt = updatedAt
	s.accounts[key] = balance
	s.markBalanceLocked(key)
	return balance.Snapshot(), nil
}

func (s *MemoryStore) EnsureAccounts(
	ctx context.Context,
	userID int64,
	currencies []string,
	updatedAt int64,
) ([]BalanceSnapshot, error) {
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	balances := make([]BalanceSnapshot, 0, len(currencies))
	for _, currency := range currencies {
		key := accountKey{userID: userID, currency: currency}
		balance, ok := s.accounts[key]
		if !ok {
			balance = NewBalance(userID, currency)
			balance.updatedAt = updatedAt
			s.accounts[key] = balance
			s.markBalanceLocked(key)
		}
		balances = append(balances, balance.Snapshot())
	}
	return balances, nil
}

func (s *MemoryStore) CreditDeposit(
	ctx context.Context,
	reference string,
	userID int64,
	currency string,
	amount Amount,
	createdAt int64,
) (BalanceSnapshot, error) {
	if err := contextError(ctx); err != nil {
		return BalanceSnapshot{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	balance, ok := s.accounts[accountKey{userID: userID, currency: currency}]
	if !ok {
		return BalanceSnapshot{}, ErrAccountNotFound
	}
	if existing, ok := s.operations[reference]; ok {
		if existing.kind == string(EntryDeposit) &&
			existing.userID == userID &&
			existing.currency == currency &&
			existing.amount == amount {
			return balance.Snapshot(), nil
		}
		return BalanceSnapshot{}, ErrOperationConflict
	}
	if err := balance.Credit(amount); err != nil {
		return BalanceSnapshot{}, err
	}
	s.markBalanceLocked(accountKey{userID: userID, currency: currency})
	s.operations[reference] = accountOperationState{
		kind:     string(EntryDeposit),
		userID:   userID,
		currency: currency,
		amount:   amount,
	}
	s.rememberOperation(reference)
	s.appendEntry(LedgerEntry{
		Reference:      reference,
		Kind:           EntryDeposit,
		UserID:         userID,
		Currency:       currency,
		AvailableDelta: amount,
	}, createdAt)
	return balance.Snapshot(), nil
}

func (s *MemoryStore) Balance(ctx context.Context, userID int64, currency string) (BalanceSnapshot, error) {
	if err := contextError(ctx); err != nil {
		return BalanceSnapshot{}, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()

	balance, ok := s.accounts[accountKey{userID: userID, currency: currency}]
	if !ok {
		return BalanceSnapshot{}, ErrAccountNotFound
	}
	return balance.Snapshot(), nil
}

func (s *MemoryStore) ListBalances(ctx context.Context, userID int64) ([]BalanceSnapshot, error) {
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()

	balances := make([]BalanceSnapshot, 0)
	for key, balance := range s.accounts {
		if key.userID == userID {
			balances = append(balances, balance.Snapshot())
		}
	}
	return balances, nil
}

func (s *MemoryStore) Reserve(ctx context.Context, reservationID string, userID int64, currency string, amount Amount, createdAt int64) error {
	if err := contextError(ctx); err != nil {
		return err
	}
	orderID, _ := parseOrderReservationID(reservationID)
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reserveRefLocked(reservationID, orderID, userID, currency, amount, createdAt)
}

func (s *MemoryStore) ReserveOrder(
	ctx context.Context,
	orderID uint64,
	userID int64,
	currency string,
	amount Amount,
	createdAt int64,
) error {
	if orderID == 0 {
		return ErrInvalidReservation
	}
	if err := contextError(ctx); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	reservationID := ""
	if s.keepLedger {
		reservationID = formatOrderReservationID(orderID)
	}
	return s.reserveRefLocked(reservationID, orderID, userID, currency, amount, createdAt)
}

func (s *MemoryStore) reserveLocked(reservationID string, userID int64, currency string, amount Amount, createdAt int64) error {
	orderID, _ := parseOrderReservationID(reservationID)
	return s.reserveRefLocked(reservationID, orderID, userID, currency, amount, createdAt)
}

func (s *MemoryStore) reserveRefLocked(
	reservationID string,
	orderID uint64,
	userID int64,
	currency string,
	amount Amount,
	createdAt int64,
) error {
	if existing, ok := s.reservationRefLocked(reservationID, orderID); ok {
		if existing.userID == userID && existing.currency == currency && existing.amount == amount {
			return nil
		}
		return ErrReservationConflict
	}

	balance, ok := s.accounts[accountKey{userID: userID, currency: currency}]
	if !ok {
		return ErrAccountNotFound
	}
	if err := balance.Freeze(amount); err != nil {
		return err
	}
	s.markBalanceLocked(accountKey{userID: userID, currency: currency})
	s.setReservationRefLocked(reservationID, orderID, reservationState{
		userID:    userID,
		currency:  currency,
		amount:    amount,
		remaining: amount,
	})
	if s.keepLedger {
		ledgerID := reservationID
		if ledgerID == "" {
			ledgerID = formatOrderReservationID(orderID)
		}
		s.appendEntry(LedgerEntry{
			Reference:      ledgerID,
			ReservationID:  ledgerID,
			Kind:           EntryReserve,
			UserID:         userID,
			Currency:       currency,
			AvailableDelta: -amount,
			FrozenDelta:    amount,
		}, createdAt)
	}
	return nil
}

func (s *MemoryStore) ReleaseReservation(ctx context.Context, reservationID string, createdAt int64) (Amount, error) {
	if err := contextError(ctx); err != nil {
		return 0, err
	}
	orderID, _ := parseOrderReservationID(reservationID)
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.releaseReservationRefLocked(reservationID, orderID, createdAt)
}

func (s *MemoryStore) releaseReservationLocked(reservationID string, createdAt int64) (Amount, error) {
	orderID, _ := parseOrderReservationID(reservationID)
	return s.releaseReservationRefLocked(reservationID, orderID, createdAt)
}

func (s *MemoryStore) ReleaseReservationOrder(
	ctx context.Context,
	orderID uint64,
	createdAt int64,
) (Amount, error) {
	if orderID == 0 {
		return 0, ErrInvalidReservation
	}
	if err := contextError(ctx); err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.releaseReservationRefLocked("", orderID, createdAt)
}

func (s *MemoryStore) releaseReservationRefLocked(
	reservationID string,
	orderID uint64,
	createdAt int64,
) (Amount, error) {
	reservation, ok := s.reservationRefLocked(reservationID, orderID)
	if !ok {
		return 0, ErrReservationNotFound
	}
	balance := s.accounts[accountKey{userID: reservation.userID, currency: reservation.currency}]
	released := reservation.remaining
	if released > 0 {
		if err := balance.Unfreeze(released); err != nil {
			return 0, err
		}
		s.markBalanceLocked(accountKey{
			userID:   reservation.userID,
			currency: reservation.currency,
		})
	}
	s.deleteReservationRefLocked(reservationID, orderID)

	if released > 0 && s.keepLedger {
		ledgerID := reservationID
		if ledgerID == "" {
			ledgerID = formatOrderReservationID(orderID)
		}
		s.appendEntry(LedgerEntry{
			Reference:      ledgerID,
			ReservationID:  ledgerID,
			Kind:           EntryRelease,
			UserID:         reservation.userID,
			Currency:       reservation.currency,
			AvailableDelta: released,
			FrozenDelta:    -released,
		}, createdAt)
	}
	return released, nil
}

func (s *MemoryStore) ReleaseReservations(
	ctx context.Context,
	reservationIDs []string,
	createdAt int64,
) ([]Amount, []error) {
	amounts := make([]Amount, len(reservationIDs))
	errs := make([]error, len(reservationIDs))
	if err := contextError(ctx); err != nil {
		for i := range errs {
			errs[i] = err
		}
		return amounts, errs
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.releaseReservationsLocked(reservationIDs, createdAt)
}

func (s *MemoryStore) releaseReservationsLocked(reservationIDs []string, createdAt int64) ([]Amount, []error) {
	amounts := make([]Amount, len(reservationIDs))
	errs := make([]error, len(reservationIDs))
	changed := make(map[accountKey]struct{}, len(reservationIDs))
	releasedIDs := make(map[string]struct{}, len(reservationIDs))
	for i, reservationID := range reservationIDs {
		if _, duplicate := releasedIDs[reservationID]; duplicate {
			errs[i] = ErrReservationNotFound
			continue
		}
		reservation, ok := s.reservationLocked(reservationID)
		if !ok {
			errs[i] = ErrReservationNotFound
			continue
		}
		key := accountKey{
			userID:   reservation.userID,
			currency: reservation.currency,
		}
		balance := s.accounts[key]
		if balance == nil {
			errs[i] = ErrAccountNotFound
			continue
		}
		released := reservation.remaining
		if released > 0 {
			if err := balance.Unfreeze(released); err != nil {
				errs[i] = err
				continue
			}
			changed[key] = struct{}{}
			s.appendEntry(LedgerEntry{
				Reference:      reservationID,
				ReservationID:  reservationID,
				Kind:           EntryRelease,
				UserID:         reservation.userID,
				Currency:       reservation.currency,
				AvailableDelta: released,
				FrozenDelta:    -released,
			}, createdAt)
		}
		s.deleteReservationLocked(reservationID)
		releasedIDs[reservationID] = struct{}{}
		amounts[i] = released
	}
	for key := range changed {
		s.markBalanceLocked(key)
	}
	return amounts, errs
}

func (s *MemoryStore) SettleWithdrawal(
	ctx context.Context,
	reference string,
	reservationID string,
	createdAt int64,
) error {
	if err := contextError(ctx); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	reservation, ok := s.reservationLocked(reservationID)
	if !ok {
		if existing, found := s.operations[reference]; found {
			if existing.kind == string(EntryWithdrawal) && existing.reservationID == reservationID {
				return nil
			}
			return ErrOperationConflict
		}
		return ErrReservationNotFound
	}
	if existing, found := s.operations[reference]; found {
		if existing.kind == string(EntryWithdrawal) &&
			existing.reservationID == reservationID &&
			existing.userID == reservation.userID &&
			existing.currency == reservation.currency &&
			existing.amount == reservation.amount {
			return nil
		}
		return ErrOperationConflict
	}
	if reservation.remaining <= 0 || reservation.remaining != reservation.amount {
		return ErrReservationConflict
	}

	balance := s.accounts[accountKey{userID: reservation.userID, currency: reservation.currency}]
	if balance == nil {
		return ErrAccountNotFound
	}
	amount := reservation.remaining
	if err := balance.DeductFrozen(amount); err != nil {
		return err
	}
	s.markBalanceLocked(accountKey{
		userID:   reservation.userID,
		currency: reservation.currency,
	})
	reservation.remaining = 0
	s.setReservationLocked(reservationID, reservation)
	s.operations[reference] = accountOperationState{
		kind:          string(EntryWithdrawal),
		reservationID: reservationID,
		userID:        reservation.userID,
		currency:      reservation.currency,
		amount:        reservation.amount,
	}
	s.rememberOperation(reference)
	s.appendEntry(LedgerEntry{
		Reference:     reference,
		ReservationID: reservationID,
		Kind:          EntryWithdrawal,
		UserID:        reservation.userID,
		Currency:      reservation.currency,
		FrozenDelta:   -amount,
	}, createdAt)
	return nil
}

func (s *MemoryStore) ReleaseWithdrawal(
	ctx context.Context,
	reference string,
	reservationID string,
	createdAt int64,
) error {
	if err := contextError(ctx); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	reservation, ok := s.reservationLocked(reservationID)
	if !ok {
		if existing, found := s.operations[reference]; found {
			if existing.kind == string(EntryRelease) && existing.reservationID == reservationID {
				return nil
			}
			return ErrOperationConflict
		}
		return ErrReservationNotFound
	}
	if existing, found := s.operations[reference]; found {
		if existing.kind == string(EntryRelease) &&
			existing.reservationID == reservationID &&
			existing.userID == reservation.userID &&
			existing.currency == reservation.currency &&
			existing.amount == reservation.amount {
			return nil
		}
		return ErrOperationConflict
	}

	balance := s.accounts[accountKey{userID: reservation.userID, currency: reservation.currency}]
	if balance == nil {
		return ErrAccountNotFound
	}
	released := reservation.remaining
	if released > 0 {
		if err := balance.Unfreeze(released); err != nil {
			return err
		}
		s.markBalanceLocked(accountKey{
			userID:   reservation.userID,
			currency: reservation.currency,
		})
	}
	s.deleteReservationLocked(reservationID)
	s.operations[reference] = accountOperationState{
		kind:          string(EntryRelease),
		reservationID: reservationID,
		userID:        reservation.userID,
		currency:      reservation.currency,
		amount:        reservation.amount,
	}
	s.rememberOperation(reference)
	if released > 0 {
		s.appendEntry(LedgerEntry{
			Reference:      reference,
			ReservationID:  reservationID,
			Kind:           EntryRelease,
			UserID:         reservation.userID,
			Currency:       reservation.currency,
			AvailableDelta: released,
			FrozenDelta:    -released,
		}, createdAt)
	}
	return nil
}

func (s *MemoryStore) SettleReservation(ctx context.Context, reference, reservationID string, toUserID int64, amount Amount, createdAt int64) error {
	if err := contextError(ctx); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	key := settlementKey{reference: reference, reservationID: reservationID}
	if existing, ok := s.settlements[key]; ok {
		if existing.toUserID == toUserID && existing.amount == amount {
			return nil
		}
		return ErrSettlementConflict
	}

	reservation, ok := s.reservationLocked(reservationID)
	if !ok {
		return ErrReservationNotFound
	}
	if reservation.remaining < amount {
		return ErrInsufficientFunds
	}

	fromKey := accountKey{userID: reservation.userID, currency: reservation.currency}
	toKey := accountKey{userID: toUserID, currency: reservation.currency}
	toBalance, ok := s.accounts[toKey]
	if !ok {
		return ErrAccountNotFound
	}
	if fromKey == toKey {
		if err := toBalance.Unfreeze(amount); err != nil {
			return err
		}
	} else {
		fromBalance := s.accounts[fromKey]
		if err := fromBalance.DeductFrozen(amount); err != nil {
			return err
		}
		if !toBalance.canCredit(amount) {
			fromBalance.restoreFrozen(amount)
			return ErrAmountOverflow
		}
		if err := toBalance.Credit(amount); err != nil {
			fromBalance.restoreFrozen(amount)
			return err
		}
	}
	s.markBalanceLocked(fromKey)
	if toKey != fromKey {
		s.markBalanceLocked(toKey)
	}
	reservation.remaining -= amount

	s.setReservationLocked(reservationID, reservation)
	s.settlements[key] = settlementState{
		toUserID: toUserID,
		currency: reservation.currency,
		amount:   amount,
	}
	s.rememberSettlement(key)
	s.appendEntry(LedgerEntry{
		Reference:     reference,
		ReservationID: reservationID,
		Kind:          EntrySettlementDebit,
		UserID:        reservation.userID,
		Currency:      reservation.currency,
		FrozenDelta:   -amount,
	}, createdAt)
	s.appendEntry(LedgerEntry{
		Reference:      reference,
		ReservationID:  reservationID,
		Kind:           EntrySettlementCredit,
		UserID:         toUserID,
		Currency:       reservation.currency,
		AvailableDelta: amount,
	}, createdAt)
	return nil
}

func (s *MemoryStore) SettleTrade(ctx context.Context, settlement TradeSettlement, createdAt int64) error {
	if err := contextError(ctx); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.settleTradeLocked(settlement, createdAt)
}

func (s *MemoryStore) settleTradeLocked(settlement TradeSettlement, createdAt int64) error {
	if existing, ok := s.tradeSettlements[settlement.Reference]; ok {
		if existing.settlement == settlement {
			return nil
		}
		return ErrSettlementConflict
	}

	buyerQuoteReservation, ok := s.reservationLocked(settlement.BuyerQuoteReservationID)
	if !ok {
		return ErrReservationNotFound
	}
	sellerBaseReservation, ok := s.reservationLocked(settlement.SellerBaseReservationID)
	if !ok {
		return ErrReservationNotFound
	}
	if buyerQuoteReservation.userID != settlement.BuyerUserID ||
		buyerQuoteReservation.currency != settlement.QuoteCurrency ||
		buyerQuoteReservation.remaining < settlement.QuoteAmount {
		return ErrReservationConflict
	}
	if sellerBaseReservation.userID != settlement.SellerUserID ||
		sellerBaseReservation.currency != settlement.BaseCurrency ||
		sellerBaseReservation.remaining < settlement.BaseAmount {
		return ErrReservationConflict
	}

	buyerQuoteBalance := s.accounts[accountKey{userID: settlement.BuyerUserID, currency: settlement.QuoteCurrency}]
	sellerQuoteBalance := s.accounts[accountKey{userID: settlement.SellerUserID, currency: settlement.QuoteCurrency}]
	sellerBaseBalance := s.accounts[accountKey{userID: settlement.SellerUserID, currency: settlement.BaseCurrency}]
	buyerBaseBalance := s.accounts[accountKey{userID: settlement.BuyerUserID, currency: settlement.BaseCurrency}]
	if buyerQuoteBalance == nil || sellerQuoteBalance == nil || sellerBaseBalance == nil || buyerBaseBalance == nil {
		return ErrAccountNotFound
	}

	sameAccount := settlement.BuyerUserID == settlement.SellerUserID
	if !sameAccount {
		if !buyerQuoteBalance.canDeductFrozen(settlement.QuoteAmount) {
			return ErrInsufficientFrozen
		}
		if !sellerBaseBalance.canDeductFrozen(settlement.BaseAmount) {
			return ErrInsufficientFrozen
		}
		if !sellerQuoteBalance.canCredit(settlement.QuoteAmount) ||
			!buyerBaseBalance.canCredit(settlement.BaseAmount) {
			return ErrAmountOverflow
		}
	}

	if sameAccount {
		if err := buyerQuoteBalance.Unfreeze(settlement.QuoteAmount); err != nil {
			return err
		}
	} else {
		if err := buyerQuoteBalance.DeductFrozen(settlement.QuoteAmount); err != nil {
			return err
		}
		if err := sellerQuoteBalance.Credit(settlement.QuoteAmount); err != nil {
			buyerQuoteBalance.restoreFrozen(settlement.QuoteAmount)
			return err
		}
	}

	if sameAccount {
		if err := sellerBaseBalance.Unfreeze(settlement.BaseAmount); err != nil {
			_ = buyerQuoteBalance.Freeze(settlement.QuoteAmount)
			return err
		}
	} else {
		if err := sellerBaseBalance.DeductFrozen(settlement.BaseAmount); err != nil {
			sellerQuoteBalance.revertCredit(settlement.QuoteAmount)
			buyerQuoteBalance.restoreFrozen(settlement.QuoteAmount)
			return err
		}
		if err := buyerBaseBalance.Credit(settlement.BaseAmount); err != nil {
			sellerBaseBalance.restoreFrozen(settlement.BaseAmount)
			sellerQuoteBalance.revertCredit(settlement.QuoteAmount)
			buyerQuoteBalance.restoreFrozen(settlement.QuoteAmount)
			return err
		}
	}
	changed := map[accountKey]struct{}{
		{userID: settlement.BuyerUserID, currency: settlement.QuoteCurrency}:  {},
		{userID: settlement.SellerUserID, currency: settlement.QuoteCurrency}: {},
		{userID: settlement.SellerUserID, currency: settlement.BaseCurrency}:  {},
		{userID: settlement.BuyerUserID, currency: settlement.BaseCurrency}:   {},
	}
	for key := range changed {
		s.markBalanceLocked(key)
	}

	buyerQuoteReservation.remaining -= settlement.QuoteAmount
	sellerBaseReservation.remaining -= settlement.BaseAmount
	if buyerQuoteReservation.remaining == 0 {
		s.deleteReservationLocked(settlement.BuyerQuoteReservationID)
	} else {
		s.setReservationLocked(settlement.BuyerQuoteReservationID, buyerQuoteReservation)
	}
	if sellerBaseReservation.remaining == 0 {
		s.deleteReservationLocked(settlement.SellerBaseReservationID)
	} else {
		s.setReservationLocked(settlement.SellerBaseReservationID, sellerBaseReservation)
	}
	s.tradeSettlements[settlement.Reference] = tradeSettlementState{settlement: settlement}
	s.rememberTradeSettlement(settlement.Reference)
	s.appendEntry(LedgerEntry{
		Reference:     settlement.Reference,
		ReservationID: settlement.BuyerQuoteReservationID,
		Kind:          EntrySettlementDebit,
		UserID:        settlement.BuyerUserID,
		Currency:      settlement.QuoteCurrency,
		FrozenDelta:   -settlement.QuoteAmount,
	}, createdAt)
	s.appendEntry(LedgerEntry{
		Reference:      settlement.Reference,
		ReservationID:  settlement.BuyerQuoteReservationID,
		Kind:           EntrySettlementCredit,
		UserID:         settlement.SellerUserID,
		Currency:       settlement.QuoteCurrency,
		AvailableDelta: settlement.QuoteAmount,
	}, createdAt)
	s.appendEntry(LedgerEntry{
		Reference:     settlement.Reference,
		ReservationID: settlement.SellerBaseReservationID,
		Kind:          EntrySettlementDebit,
		UserID:        settlement.SellerUserID,
		Currency:      settlement.BaseCurrency,
		FrozenDelta:   -settlement.BaseAmount,
	}, createdAt)
	s.appendEntry(LedgerEntry{
		Reference:      settlement.Reference,
		ReservationID:  settlement.SellerBaseReservationID,
		Kind:           EntrySettlementCredit,
		UserID:         settlement.BuyerUserID,
		Currency:       settlement.BaseCurrency,
		AvailableDelta: settlement.BaseAmount,
	}, createdAt)
	return nil
}

func (s *MemoryStore) SettleTrades(
	ctx context.Context,
	settlements []TradeSettlement,
	createdAt int64,
) error {
	if err := contextError(ctx); err != nil {
		return err
	}
	if len(settlements) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.settleTradesLocked(settlements, createdAt)
}

func (s *MemoryStore) settleTradesLocked(settlements []TradeSettlement, createdAt int64) error {
	maxEntries := 4 * len(settlements)
	plannedReservations := make(map[string]reservationState, maxEntries)
	removedReservations := make(map[string]struct{}, maxEntries)
	plannedBalances := make(map[accountKey]BalanceSnapshot, maxEntries)
	seenTrades := make(map[string]TradeSettlement, len(settlements))
	newTrades := make([]TradeSettlement, 0, len(settlements))

	reservationForPlan := func(reservationID string) (reservationState, bool) {
		if _, removed := removedReservations[reservationID]; removed {
			return reservationState{}, false
		}
		if reservation, ok := plannedReservations[reservationID]; ok {
			return reservation, true
		}
		reservation, ok := s.reservationLocked(reservationID)
		return reservation, ok
	}
	balanceForPlan := func(key accountKey) (BalanceSnapshot, bool) {
		if balance, ok := plannedBalances[key]; ok {
			return balance, true
		}
		balance, ok := s.accounts[key]
		if !ok {
			return BalanceSnapshot{}, false
		}
		return balance.Snapshot(), true
	}

	for _, settlement := range settlements {
		if existing, ok := s.tradeSettlements[settlement.Reference]; ok {
			if existing.settlement == settlement {
				continue
			}
			return ErrSettlementConflict
		}
		if existing, ok := seenTrades[settlement.Reference]; ok {
			if existing == settlement {
				continue
			}
			return ErrSettlementConflict
		}

		buyerQuote, ok := reservationForPlan(settlement.BuyerQuoteReservationID)
		if !ok {
			return ErrReservationNotFound
		}
		sellerBase, ok := reservationForPlan(settlement.SellerBaseReservationID)
		if !ok {
			return ErrReservationNotFound
		}
		if buyerQuote.userID != settlement.BuyerUserID ||
			buyerQuote.currency != settlement.QuoteCurrency ||
			buyerQuote.remaining < settlement.QuoteAmount {
			return ErrReservationConflict
		}
		if sellerBase.userID != settlement.SellerUserID ||
			sellerBase.currency != settlement.BaseCurrency ||
			sellerBase.remaining < settlement.BaseAmount {
			return ErrReservationConflict
		}

		buyerQuoteKey := accountKey{
			userID:   settlement.BuyerUserID,
			currency: settlement.QuoteCurrency,
		}
		sellerQuoteKey := accountKey{
			userID:   settlement.SellerUserID,
			currency: settlement.QuoteCurrency,
		}
		sellerBaseKey := accountKey{
			userID:   settlement.SellerUserID,
			currency: settlement.BaseCurrency,
		}
		buyerBaseKey := accountKey{
			userID:   settlement.BuyerUserID,
			currency: settlement.BaseCurrency,
		}
		buyerQuoteBalance, ok := balanceForPlan(buyerQuoteKey)
		if !ok {
			return ErrAccountNotFound
		}
		sellerQuoteBalance, ok := balanceForPlan(sellerQuoteKey)
		if !ok {
			return ErrAccountNotFound
		}
		sellerBaseBalance, ok := balanceForPlan(sellerBaseKey)
		if !ok {
			return ErrAccountNotFound
		}
		buyerBaseBalance, ok := balanceForPlan(buyerBaseKey)
		if !ok {
			return ErrAccountNotFound
		}

		if settlement.BuyerUserID == settlement.SellerUserID {
			if buyerQuoteBalance.Frozen < settlement.QuoteAmount {
				return ErrInsufficientFrozen
			}
			if buyerQuoteBalance.Available > math.MaxInt64-settlement.QuoteAmount {
				return ErrAmountOverflow
			}
			buyerQuoteBalance.Frozen -= settlement.QuoteAmount
			buyerQuoteBalance.Available += settlement.QuoteAmount
			plannedBalances[buyerQuoteKey] = buyerQuoteBalance

			if sellerBaseBalance.Frozen < settlement.BaseAmount {
				return ErrInsufficientFrozen
			}
			if sellerBaseBalance.Available > math.MaxInt64-settlement.BaseAmount {
				return ErrAmountOverflow
			}
			sellerBaseBalance.Frozen -= settlement.BaseAmount
			sellerBaseBalance.Available += settlement.BaseAmount
			plannedBalances[sellerBaseKey] = sellerBaseBalance
		} else {
			if buyerQuoteBalance.Frozen < settlement.QuoteAmount {
				return ErrInsufficientFrozen
			}
			if sellerBaseBalance.Frozen < settlement.BaseAmount {
				return ErrInsufficientFrozen
			}
			if sellerQuoteBalance.Available > math.MaxInt64-settlement.QuoteAmount ||
				buyerBaseBalance.Available > math.MaxInt64-settlement.BaseAmount {
				return ErrAmountOverflow
			}
			buyerQuoteBalance.Frozen -= settlement.QuoteAmount
			sellerQuoteBalance.Available += settlement.QuoteAmount
			sellerBaseBalance.Frozen -= settlement.BaseAmount
			buyerBaseBalance.Available += settlement.BaseAmount
			plannedBalances[buyerQuoteKey] = buyerQuoteBalance
			plannedBalances[sellerQuoteKey] = sellerQuoteBalance
			plannedBalances[sellerBaseKey] = sellerBaseBalance
			plannedBalances[buyerBaseKey] = buyerBaseBalance
		}

		buyerQuote.remaining -= settlement.QuoteAmount
		if buyerQuote.remaining == 0 {
			delete(plannedReservations, settlement.BuyerQuoteReservationID)
			removedReservations[settlement.BuyerQuoteReservationID] = struct{}{}
		} else {
			plannedReservations[settlement.BuyerQuoteReservationID] = buyerQuote
		}
		sellerBase.remaining -= settlement.BaseAmount
		if sellerBase.remaining == 0 {
			delete(plannedReservations, settlement.SellerBaseReservationID)
			removedReservations[settlement.SellerBaseReservationID] = struct{}{}
		} else {
			plannedReservations[settlement.SellerBaseReservationID] = sellerBase
		}

		seenTrades[settlement.Reference] = settlement
		newTrades = append(newTrades, settlement)
	}

	now := time.Now().UnixMilli()
	for key, balance := range plannedBalances {
		s.accounts[key].applySnapshot(balance, now)
		s.markBalanceLocked(key)
	}
	for reservationID, reservation := range plannedReservations {
		s.setReservationLocked(reservationID, reservation)
	}
	for reservationID := range removedReservations {
		s.deleteReservationLocked(reservationID)
	}
	for _, settlement := range newTrades {
		s.tradeSettlements[settlement.Reference] = tradeSettlementState{settlement: settlement}
		s.rememberTradeSettlement(settlement.Reference)
		s.appendTradeSettlementEntries(settlement, createdAt)
	}
	return nil
}

func (s *MemoryStore) Ledger(ctx context.Context) ([]LedgerEntry, error) {
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()

	entries := make([]LedgerEntry, len(s.ledger))
	copy(entries, s.ledger)
	return entries, nil
}

func (s *MemoryStore) appendEntry(entry LedgerEntry, createdAt int64) {
	if !s.keepLedger {
		return
	}
	s.nextLedgerID++
	entry.ID = s.nextLedgerID
	entry.CreatedAt = createdAt
	s.ledger = append(s.ledger, entry)
}

func (s *MemoryStore) appendTradeSettlementEntries(
	settlement TradeSettlement,
	createdAt int64,
) {
	s.appendEntry(LedgerEntry{
		Reference:     settlement.Reference,
		ReservationID: settlement.BuyerQuoteReservationID,
		Kind:          EntrySettlementDebit,
		UserID:        settlement.BuyerUserID,
		Currency:      settlement.QuoteCurrency,
		FrozenDelta:   -settlement.QuoteAmount,
	}, createdAt)
	s.appendEntry(LedgerEntry{
		Reference:      settlement.Reference,
		ReservationID:  settlement.BuyerQuoteReservationID,
		Kind:           EntrySettlementCredit,
		UserID:         settlement.SellerUserID,
		Currency:       settlement.QuoteCurrency,
		AvailableDelta: settlement.QuoteAmount,
	}, createdAt)
	s.appendEntry(LedgerEntry{
		Reference:     settlement.Reference,
		ReservationID: settlement.SellerBaseReservationID,
		Kind:          EntrySettlementDebit,
		UserID:        settlement.SellerUserID,
		Currency:      settlement.BaseCurrency,
		FrozenDelta:   -settlement.BaseAmount,
	}, createdAt)
	s.appendEntry(LedgerEntry{
		Reference:      settlement.Reference,
		ReservationID:  settlement.SellerBaseReservationID,
		Kind:           EntrySettlementCredit,
		UserID:         settlement.BuyerUserID,
		Currency:       settlement.BaseCurrency,
		AvailableDelta: settlement.BaseAmount,
	}, createdAt)
}

func (s *MemoryStore) rememberSettlement(key settlementKey) {
	s.settlementOrder.add(key, s.historyLimit, func(evicted settlementKey) {
		delete(s.settlements, evicted)
	})
}

func (s *MemoryStore) rememberTradeSettlement(reference string) {
	s.tradeSettlementOrder.add(reference, s.historyLimit, func(evicted string) {
		delete(s.tradeSettlements, evicted)
	})
}

func (s *MemoryStore) rememberOperation(reference string) {
	s.operationOrder.add(reference, s.historyLimit, func(evicted string) {
		delete(s.operations, evicted)
	})
}

func (b *Balance) applySnapshot(snapshot BalanceSnapshot, updatedAt int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.available = snapshot.Available
	b.frozen = snapshot.Frozen
	b.updatedAt = updatedAt
}

func contextError(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
		return nil
	}
}

// ApplyMutationBatch applies a contiguous ordered batch while holding the
// memory lock once. It is used by the pipelined command coordinator, where the
// coordinator already guarantees command order. Unsupported mutation kinds are
// left to the caller's scalar fallback.
func (s *MemoryStore) ApplyMutationBatch(
	ctx context.Context,
	mutations []Mutation,
) []error {
	return s.ApplyMutationBatchInto(ctx, mutations, nil)
}

// ApplyMutationBatchInto is the allocation-free form used by the ordered
// coordinator. Callers must not reuse results while a subsequent call is in
// flight.
func (s *MemoryStore) ApplyMutationBatchInto(
	ctx context.Context,
	mutations []Mutation,
	results []error,
) []error {
	if cap(results) < len(mutations) {
		results = make([]error, len(mutations))
	} else {
		results = results[:len(mutations)]
		clear(results)
	}
	if err := contextError(ctx); err != nil {
		for i := range results {
			results[i] = err
		}
		return results
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	stopped := false
	for i, mutation := range mutations {
		if stopped {
			results[i] = ErrMutationBatchStopped
			continue
		}
		var err error
		switch mutation.Kind {
		case MutationReserve:
			if mutation.ReservationOrderID != 0 {
				err = s.reserveRefLocked(
					mutation.ReservationID,
					mutation.ReservationOrderID,
					mutation.UserID,
					mutation.Currency,
					mutation.Amount,
					mutation.CreatedAt,
				)
			} else {
				err = s.reserveLocked(
					mutation.ReservationID,
					mutation.UserID,
					mutation.Currency,
					mutation.Amount,
					mutation.CreatedAt,
				)
			}
		case MutationReleaseReservation:
			if mutation.ReservationOrderID != 0 {
				_, err = s.releaseReservationRefLocked(
					mutation.ReservationID,
					mutation.ReservationOrderID,
					mutation.CreatedAt,
				)
			} else {
				_, err = s.releaseReservationLocked(mutation.ReservationID, mutation.CreatedAt)
			}
		case MutationSettleTrade:
			err = s.settleTradeLocked(mutation.Settlement, mutation.CreatedAt)
		case MutationSettleTrades:
			err = s.settleTradesLocked(mutation.Settlements, mutation.CreatedAt)
		case MutationReleaseReservations:
			_, errs := s.releaseReservationsLocked(mutation.ReleaseReservationIDs, mutation.CreatedAt)
			for _, candidate := range errs {
				if candidate != nil {
					err = candidate
					break
				}
			}
		default:
			err = ErrMutationBatchUnsupported
		}
		results[i] = err
		if err != nil &&
			!errors.Is(err, ErrReservationNotFound) &&
			!errors.Is(err, ErrOperationNotFound) {
			stopped = true
		}
	}
	return results
}
