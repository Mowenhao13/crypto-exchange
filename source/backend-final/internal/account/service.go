package account

import (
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

type tradeSettlementState struct {
	settlement TradeSettlement
}

// Service holds the transaction/map lock, while each Balance also guards its
// own state. This is the linearizable baseline; account sharding can replace the
// service-wide lock once the write path is measured under production load.
type Service struct {
	mu               sync.RWMutex
	accounts         map[accountKey]*Balance
	reservations     map[string]reservationState
	settlements      map[settlementKey]settlementState
	tradeSettlements map[string]tradeSettlementState
	ledger           []LedgerEntry
	nextLedgerID     int64
	now              func() time.Time
}

func NewService() *Service {
	return &Service{
		accounts:         make(map[accountKey]*Balance),
		reservations:     make(map[string]reservationState),
		settlements:      make(map[settlementKey]settlementState),
		tradeSettlements: make(map[string]tradeSettlementState),
		now:              time.Now,
	}
}

func (s *Service) EnsureAccount(userID int64, currency string) (BalanceSnapshot, error) {
	currency, err := validateAccount(userID, currency)
	if err != nil {
		return BalanceSnapshot{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	key := accountKey{userID: userID, currency: currency}
	if balance, ok := s.accounts[key]; ok {
		return balance.Snapshot(), nil
	}
	balance := NewBalance(userID, currency)
	s.accounts[key] = balance
	return balance.Snapshot(), nil
}

func (s *Service) Deposit(userID int64, currency string, amount Amount) (BalanceSnapshot, error) {
	currency, err := validateAccount(userID, currency)
	if err != nil {
		return BalanceSnapshot{}, err
	}
	if amount <= 0 {
		return BalanceSnapshot{}, ErrInvalidAmount
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	key := accountKey{userID: userID, currency: currency}
	balance, ok := s.accounts[key]
	if !ok {
		return BalanceSnapshot{}, ErrAccountNotFound
	}
	if err := balance.Credit(amount); err != nil {
		return BalanceSnapshot{}, err
	}
	s.appendEntry(LedgerEntry{
		Reference:      "deposit",
		Kind:           EntryDeposit,
		UserID:         userID,
		Currency:       currency,
		AvailableDelta: amount,
	})
	return balance.Snapshot(), nil
}

func (s *Service) Balance(userID int64, currency string) (BalanceSnapshot, error) {
	currency, err := validateAccount(userID, currency)
	if err != nil {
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

func (s *Service) ListBalances(userID int64) []BalanceSnapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()

	balances := make([]BalanceSnapshot, 0)
	for key, balance := range s.accounts {
		if key.userID == userID {
			balances = append(balances, balance.Snapshot())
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

// SettleTrade consumes the buyer's quote reservation and the seller's base
// reservation as one account transaction. Either both asset legs are applied or
// neither is.
func (s *Service) SettleTrade(settlement TradeSettlement) error {
	settlement.Reference = strings.TrimSpace(settlement.Reference)
	settlement.BuyerQuoteReservationID = strings.TrimSpace(settlement.BuyerQuoteReservationID)
	settlement.SellerBaseReservationID = strings.TrimSpace(settlement.SellerBaseReservationID)
	if settlement.Reference == "" {
		return ErrInvalidReference
	}
	if settlement.BuyerQuoteReservationID == "" || settlement.SellerBaseReservationID == "" {
		return ErrInvalidReservation
	}
	if settlement.BuyerUserID <= 0 || settlement.SellerUserID <= 0 {
		return ErrInvalidUserID
	}
	if settlement.BaseAmount <= 0 || settlement.QuoteAmount <= 0 {
		return ErrInvalidAmount
	}
	baseCurrency, err := validateAccount(settlement.BuyerUserID, settlement.BaseCurrency)
	if err != nil {
		return err
	}
	quoteCurrency, err := validateAccount(settlement.SellerUserID, settlement.QuoteCurrency)
	if err != nil {
		return err
	}
	if baseCurrency == quoteCurrency {
		return ErrInvalidCurrency
	}
	settlement.BaseCurrency = baseCurrency
	settlement.QuoteCurrency = quoteCurrency

	s.mu.Lock()
	defer s.mu.Unlock()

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
	s.reservations[settlement.BuyerQuoteReservationID] = buyerQuoteReservation
	s.reservations[settlement.SellerBaseReservationID] = sellerBaseReservation
	s.tradeSettlements[settlement.Reference] = tradeSettlementState{settlement: settlement}
	s.appendEntry(LedgerEntry{
		Reference:     settlement.Reference,
		ReservationID: settlement.BuyerQuoteReservationID,
		Kind:          EntrySettlementDebit,
		UserID:        settlement.BuyerUserID,
		Currency:      settlement.QuoteCurrency,
		FrozenDelta:   -settlement.QuoteAmount,
	})
	s.appendEntry(LedgerEntry{
		Reference:      settlement.Reference,
		ReservationID:  settlement.BuyerQuoteReservationID,
		Kind:           EntrySettlementCredit,
		UserID:         settlement.SellerUserID,
		Currency:       settlement.QuoteCurrency,
		AvailableDelta: settlement.QuoteAmount,
	})
	s.appendEntry(LedgerEntry{
		Reference:     settlement.Reference,
		ReservationID: settlement.SellerBaseReservationID,
		Kind:          EntrySettlementDebit,
		UserID:        settlement.SellerUserID,
		Currency:      settlement.BaseCurrency,
		FrozenDelta:   -settlement.BaseAmount,
	})
	s.appendEntry(LedgerEntry{
		Reference:      settlement.Reference,
		ReservationID:  settlement.SellerBaseReservationID,
		Kind:           EntrySettlementCredit,
		UserID:         settlement.BuyerUserID,
		Currency:       settlement.BaseCurrency,
		AvailableDelta: settlement.BaseAmount,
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
