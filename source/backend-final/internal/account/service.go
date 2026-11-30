package account

import (
	"math"
	"strings"
	"sync"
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

// Service serializes all balance mutations through one lock. This is the
// linearizable baseline; account sharding can replace it once the write path is
// measured under production load.
type Service struct {
	mu           sync.RWMutex
	accounts     map[accountKey]Balance
	reservations map[string]reservationState
	settlements  map[settlementKey]settlementState
	ledger       []LedgerEntry
	nextLedgerID int64
	now          func() time.Time
}

func NewService() *Service {
	return &Service{
		accounts:     make(map[accountKey]Balance),
		reservations: make(map[string]reservationState),
		settlements:  make(map[settlementKey]settlementState),
		now:          time.Now,
	}
}

func (s *Service) EnsureAccount(userID int64, currency string) (Balance, error) {
	currency, err := validateAccount(userID, currency)
	if err != nil {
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
		UpdatedAt: s.now().UnixMilli(),
	}
	s.accounts[key] = balance
	return balance, nil
}

func (s *Service) Deposit(userID int64, currency string, amount Amount) (Balance, error) {
	currency, err := validateAccount(userID, currency)
	if err != nil {
		return Balance{}, err
	}
	if amount <= 0 {
		return Balance{}, ErrInvalidAmount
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
	balance.UpdatedAt = s.now().UnixMilli()
	s.accounts[key] = balance
	s.appendEntry(LedgerEntry{
		Reference:      "deposit",
		Kind:           EntryDeposit,
		UserID:         userID,
		Currency:       currency,
		AvailableDelta: amount,
	})
	return balance, nil
}

func (s *Service) Balance(userID int64, currency string) (Balance, error) {
	currency, err := validateAccount(userID, currency)
	if err != nil {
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

func (s *Service) ListBalances(userID int64) []Balance {
	s.mu.RLock()
	defer s.mu.RUnlock()

	balances := make([]Balance, 0)
	for key, balance := range s.accounts {
		if key.userID == userID {
			balances = append(balances, balance)
		}
	}
	return balances
}

func (s *Service) Reserve(reservationID string, userID int64, currency string, amount Amount) error {
	reservationID = strings.TrimSpace(reservationID)
	if reservationID == "" {
		return ErrInvalidReservation
	}
	currency, err := validateAccount(userID, currency)
	if err != nil {
		return err
	}
	if amount <= 0 {
		return ErrInvalidAmount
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
	balance.UpdatedAt = s.now().UnixMilli()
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
	})
	return nil
}

func (s *Service) ReleaseReservation(reservationID string) (Amount, error) {
	reservationID = strings.TrimSpace(reservationID)
	if reservationID == "" {
		return 0, ErrInvalidReservation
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
	balance.UpdatedAt = s.now().UnixMilli()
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
		})
	}
	return released, nil
}

func (s *Service) SettleReservation(reference, reservationID string, toUserID int64, amount Amount) error {
	reference = strings.TrimSpace(reference)
	reservationID = strings.TrimSpace(reservationID)
	if reference == "" {
		return ErrInvalidReference
	}
	if reservationID == "" {
		return ErrInvalidReservation
	}
	if toUserID <= 0 {
		return ErrInvalidUserID
	}
	if amount <= 0 {
		return ErrInvalidAmount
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

	now := s.now().UnixMilli()
	if fromKey == toKey {
		toBalance.Frozen -= amount
		toBalance.Available += amount
		toBalance.UpdatedAt = now
		s.accounts[toKey] = toBalance
	} else {
		fromBalance := s.accounts[fromKey]
		fromBalance.Frozen -= amount
		fromBalance.UpdatedAt = now
		toBalance.Available += amount
		toBalance.UpdatedAt = now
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
	})
	s.appendEntry(LedgerEntry{
		Reference:      reference,
		ReservationID:  reservationID,
		Kind:           EntrySettlementCredit,
		UserID:         toUserID,
		Currency:       reservation.currency,
		AvailableDelta: amount,
	})
	return nil
}

func (s *Service) Ledger() []LedgerEntry {
	s.mu.RLock()
	defer s.mu.RUnlock()

	entries := make([]LedgerEntry, len(s.ledger))
	copy(entries, s.ledger)
	return entries
}

func (s *Service) appendEntry(entry LedgerEntry) {
	s.nextLedgerID++
	entry.ID = s.nextLedgerID
	entry.CreatedAt = s.now().UnixMilli()
	s.ledger = append(s.ledger, entry)
}

func validateAccount(userID int64, currency string) (string, error) {
	if userID <= 0 {
		return "", ErrInvalidUserID
	}
	normalized := strings.ToUpper(strings.TrimSpace(currency))
	if len(normalized) < 3 || len(normalized) > 16 {
		return "", ErrInvalidCurrency
	}
	for _, r := range normalized {
		if (r < 'A' || r > 'Z') && (r < '0' || r > '9') {
			return "", ErrInvalidCurrency
		}
	}
	return normalized, nil
}
