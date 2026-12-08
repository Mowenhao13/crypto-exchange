package account

import (
	"context"
	"sync"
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
	mu               sync.RWMutex
	keepLedger       bool
	accounts         map[accountKey]*Balance
	reservations     map[string]reservationState
	settlements      map[settlementKey]settlementState
	tradeSettlements map[string]tradeSettlementState
	operations       map[string]accountOperationState
	ledger           []LedgerEntry
	nextLedgerID     int64
}

type MemoryStoreOptions struct {
	KeepLedger bool
}

func NewMemoryStore(options ...MemoryStoreOptions) *MemoryStore {
	keepLedger := true
	if len(options) > 0 {
		keepLedger = options[0].KeepLedger
	}
	return &MemoryStore{
		keepLedger:       keepLedger,
		accounts:         make(map[accountKey]*Balance),
		reservations:     make(map[string]reservationState),
		settlements:      make(map[settlementKey]settlementState),
		tradeSettlements: make(map[string]tradeSettlementState),
		operations:       make(map[string]accountOperationState),
	}
}

type memoryStoreState struct {
	accounts         map[accountKey]*Balance
	reservations     map[string]reservationState
	settlements      map[settlementKey]settlementState
	tradeSettlements map[string]tradeSettlementState
	operations       map[string]accountOperationState
	ledger           []LedgerEntry
	nextLedgerID     int64
}

func (s *MemoryStore) snapshotLocked() memoryStoreState {
	accounts := make(map[accountKey]*Balance, len(s.accounts))
	for key, balance := range s.accounts {
		snapshot := balance.Snapshot()
		accounts[key] = &Balance{
			UserID:    snapshot.UserID,
			Currency:  snapshot.Currency,
			available: snapshot.Available,
			frozen:    snapshot.Frozen,
			updatedAt: snapshot.UpdatedAt,
		}
	}
	reservations := make(map[string]reservationState, len(s.reservations))
	for key, value := range s.reservations {
		reservations[key] = value
	}
	settlements := make(map[settlementKey]settlementState, len(s.settlements))
	for key, value := range s.settlements {
		settlements[key] = value
	}
	tradeSettlements := make(map[string]tradeSettlementState, len(s.tradeSettlements))
	for key, value := range s.tradeSettlements {
		tradeSettlements[key] = value
	}
	operations := make(map[string]accountOperationState, len(s.operations))
	for key, value := range s.operations {
		operations[key] = value
	}
	ledger := append([]LedgerEntry(nil), s.ledger...)
	return memoryStoreState{
		accounts:         accounts,
		reservations:     reservations,
		settlements:      settlements,
		tradeSettlements: tradeSettlements,
		operations:       operations,
		ledger:           ledger,
		nextLedgerID:     s.nextLedgerID,
	}
}

func (s *MemoryStore) restoreLocked(snapshot memoryStoreState) {
	s.accounts = snapshot.accounts
	s.reservations = snapshot.reservations
	s.settlements = snapshot.settlements
	s.tradeSettlements = snapshot.tradeSettlements
	s.operations = snapshot.operations
	s.ledger = snapshot.ledger
	s.nextLedgerID = snapshot.nextLedgerID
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
	s.operations[reference] = accountOperationState{
		kind:     string(EntryDeposit),
		userID:   userID,
		currency: currency,
		amount:   amount,
	}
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
	s.mu.Lock()
	defer s.mu.Unlock()

	if existing, ok := s.reservations[reservationID]; ok {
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
	s.reservations[reservationID] = reservationState{
		userID:    userID,
		currency:  currency,
		amount:    amount,
		remaining: amount,
	}
	s.appendEntry(LedgerEntry{
		Reference:      reservationID,
		ReservationID:  reservationID,
		Kind:           EntryReserve,
		UserID:         userID,
		Currency:       currency,
		AvailableDelta: -amount,
		FrozenDelta:    amount,
	}, createdAt)
	return nil
}

func (s *MemoryStore) ReleaseReservation(ctx context.Context, reservationID string, createdAt int64) (Amount, error) {
	if err := contextError(ctx); err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	reservation, ok := s.reservations[reservationID]
	if !ok {
		return 0, ErrReservationNotFound
	}
	balance := s.accounts[accountKey{userID: reservation.userID, currency: reservation.currency}]
	released := reservation.remaining
	if released > 0 {
		if err := balance.Unfreeze(released); err != nil {
			return 0, err
		}
	}
	delete(s.reservations, reservationID)

	if released > 0 {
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
	return released, nil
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

	reservation, ok := s.reservations[reservationID]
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
	reservation.remaining = 0
	s.reservations[reservationID] = reservation
	s.operations[reference] = accountOperationState{
		kind:          string(EntryWithdrawal),
		reservationID: reservationID,
		userID:        reservation.userID,
		currency:      reservation.currency,
		amount:        reservation.amount,
	}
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

	reservation, ok := s.reservations[reservationID]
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
	}
	delete(s.reservations, reservationID)
	s.operations[reference] = accountOperationState{
		kind:          string(EntryRelease),
		reservationID: reservationID,
		userID:        reservation.userID,
		currency:      reservation.currency,
		amount:        reservation.amount,
	}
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

	reservation, ok := s.reservations[reservationID]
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
	reservation.remaining -= amount

	s.reservations[reservationID] = reservation
	s.settlements[key] = settlementState{
		toUserID: toUserID,
		currency: reservation.currency,
		amount:   amount,
	}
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

	buyerQuoteReservation, ok := s.reservations[settlement.BuyerQuoteReservationID]
	if !ok {
		return ErrReservationNotFound
	}
	sellerBaseReservation, ok := s.reservations[settlement.SellerBaseReservationID]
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
		if !buyerQuoteBalance.canDeductFrozen(settlement.QuoteAmount) ||
			!sellerQuoteBalance.canCredit(settlement.QuoteAmount) {
			return ErrInsufficientFunds
		}
		if !sellerBaseBalance.canDeductFrozen(settlement.BaseAmount) ||
			!buyerBaseBalance.canCredit(settlement.BaseAmount) {
			return ErrInsufficientFunds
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

	buyerQuoteReservation.remaining -= settlement.QuoteAmount
	sellerBaseReservation.remaining -= settlement.BaseAmount
	if buyerQuoteReservation.remaining == 0 {
		delete(s.reservations, settlement.BuyerQuoteReservationID)
	} else {
		s.reservations[settlement.BuyerQuoteReservationID] = buyerQuoteReservation
	}
	if sellerBaseReservation.remaining == 0 {
		delete(s.reservations, settlement.SellerBaseReservationID)
	} else {
		s.reservations[settlement.SellerBaseReservationID] = sellerBaseReservation
	}
	s.tradeSettlements[settlement.Reference] = tradeSettlementState{settlement: settlement}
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
	s.mu.Lock()
	defer s.mu.Unlock()
	before := s.snapshotLocked()
	for _, settlement := range settlements {
		if err := s.settleTradeLocked(settlement, createdAt); err != nil {
			s.restoreLocked(before)
			return err
		}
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

func contextError(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
		return nil
	}
}
