package account

import (
	"context"
	"math"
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

// MemoryStore is the deterministic baseline used by unit tests and local demos.
type MemoryStore struct {
	mu           sync.RWMutex
	accounts     map[accountKey]Balance
	reservations map[string]reservationState
	settlements  map[settlementKey]settlementState
	ledger       []LedgerEntry
	nextLedgerID int64
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		accounts:     make(map[accountKey]Balance),
		reservations: make(map[string]reservationState),
		settlements:  make(map[settlementKey]settlementState),
	}
}

func (s *MemoryStore) EnsureAccount(ctx context.Context, userID int64, currency string, updatedAt int64) (Balance, error) {
	if err := contextError(ctx); err != nil {
		return Balance{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	key := accountKey{userID: userID, currency: currency}
	if balance, ok := s.accounts[key]; ok {
		return balance, nil
	}
	balance := Balance{
		UserID:    userID,
		Currency:  currency,
		UpdatedAt: updatedAt,
	}
	s.accounts[key] = balance
	return balance, nil
}

func (s *MemoryStore) Deposit(ctx context.Context, userID int64, currency string, amount Amount, createdAt int64) (Balance, error) {
	if err := contextError(ctx); err != nil {
		return Balance{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	key := accountKey{userID: userID, currency: currency}
	balance, ok := s.accounts[key]
	if !ok {
		return Balance{}, ErrAccountNotFound
	}
	if balance.Available > math.MaxInt64-amount {
		return Balance{}, ErrAmountOverflow
	}

	balance.Available += amount
	balance.UpdatedAt = createdAt
	s.accounts[key] = balance
	s.appendEntry(LedgerEntry{
		Reference:      "deposit",
		Kind:           EntryDeposit,
		UserID:         userID,
		Currency:       currency,
		AvailableDelta: amount,
		CreatedAt:      createdAt,
	})
	return balance, nil
}

func (s *MemoryStore) Balance(ctx context.Context, userID int64, currency string) (Balance, error) {
	if err := contextError(ctx); err != nil {
		return Balance{}, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()

	balance, ok := s.accounts[accountKey{userID: userID, currency: currency}]
	if !ok {
		return Balance{}, ErrAccountNotFound
	}
	return balance, nil
}

func (s *MemoryStore) ListBalances(ctx context.Context, userID int64) ([]Balance, error) {
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()

	balances := make([]Balance, 0)
	for key, balance := range s.accounts {
		if key.userID == userID {
			balances = append(balances, balance)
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

	key := accountKey{userID: userID, currency: currency}
	balance, ok := s.accounts[key]
	if !ok {
		return ErrAccountNotFound
	}
	if balance.Available < amount {
		return ErrInsufficientFunds
	}
	if balance.Frozen > math.MaxInt64-amount {
		return ErrAmountOverflow
	}

	balance.Available -= amount
	balance.Frozen += amount
	balance.UpdatedAt = createdAt
	s.accounts[key] = balance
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
		CreatedAt:      createdAt,
	})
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
	key := accountKey{userID: reservation.userID, currency: reservation.currency}
	balance := s.accounts[key]
	released := reservation.remaining

	balance.Frozen -= released
	if balance.Available > math.MaxInt64-released {
		return 0, ErrAmountOverflow
	}
	balance.Available += released
	balance.UpdatedAt = createdAt
	s.accounts[key] = balance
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
			CreatedAt:      createdAt,
		})
	}
	return released, nil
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
	if toBalance.Available > math.MaxInt64-amount {
		return ErrAmountOverflow
	}

	if fromKey == toKey {
		toBalance.Frozen -= amount
		toBalance.Available += amount
		toBalance.UpdatedAt = createdAt
		s.accounts[toKey] = toBalance
	} else {
		fromBalance := s.accounts[fromKey]
		fromBalance.Frozen -= amount
		fromBalance.UpdatedAt = createdAt
		toBalance.Available += amount
		toBalance.UpdatedAt = createdAt
		s.accounts[fromKey] = fromBalance
		s.accounts[toKey] = toBalance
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
		CreatedAt:     createdAt,
	})
	s.appendEntry(LedgerEntry{
		Reference:      reference,
		ReservationID:  reservationID,
		Kind:           EntrySettlementCredit,
		UserID:         toUserID,
		Currency:       reservation.currency,
		AvailableDelta: amount,
		CreatedAt:      createdAt,
	})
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

func (s *MemoryStore) appendEntry(entry LedgerEntry) {
	s.nextLedgerID++
	entry.ID = s.nextLedgerID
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
