package account

import (
	"errors"
	"math"
	"sync"
	"time"
)

type Amount int64

// Balance owns the lock for one user/currency account. Amount fields are
// private so every mutation goes through an atomic state transition.
type Balance struct {
	mu        sync.RWMutex
	UserID    int64
	Currency  string
	available Amount
	frozen    Amount
	updatedAt int64
}

type BalanceSnapshot struct {
	UserID    int64
	Currency  string
	Available Amount
	Frozen    Amount
	UpdatedAt int64
}

func NewBalance(userID int64, currency string) *Balance {
	return &Balance{
		UserID:    userID,
		Currency:  currency,
		updatedAt: time.Now().UnixMilli(),
	}
}

func (b *Balance) Freeze(amount Amount) error {
	if amount <= 0 {
		return ErrInvalidAmount
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	if b.available < amount {
		return ErrInsufficientFunds
	}
	if b.frozen > math.MaxInt64-amount {
		return ErrAmountOverflow
	}
	b.available -= amount
	b.frozen += amount
	b.updatedAt = time.Now().UnixMilli()
	return nil
}

func (b *Balance) Unfreeze(amount Amount) error {
	if amount <= 0 {
		return ErrInvalidAmount
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	if b.frozen < amount {
		return ErrInsufficientFrozen
	}
	if b.available > math.MaxInt64-amount {
		return ErrAmountOverflow
	}
	b.frozen -= amount
	b.available += amount
	b.updatedAt = time.Now().UnixMilli()
	return nil
}

func (b *Balance) DeductFrozen(amount Amount) error {
	if amount <= 0 {
		return ErrInvalidAmount
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	if b.frozen < amount {
		return ErrInsufficientFrozen
	}
	b.frozen -= amount
	b.updatedAt = time.Now().UnixMilli()
	return nil
}

func (b *Balance) Credit(amount Amount) error {
	if amount <= 0 {
		return ErrInvalidAmount
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.canCreditLocked(amount) {
		return ErrAmountOverflow
	}
	b.available += amount
	b.updatedAt = time.Now().UnixMilli()
	return nil
}

func (b *Balance) Snapshot() BalanceSnapshot {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return BalanceSnapshot{
		UserID:    b.UserID,
		Currency:  b.Currency,
		Available: b.available,
		Frozen:    b.frozen,
		UpdatedAt: b.updatedAt,
	}
}

func (b *Balance) canCredit(amount Amount) bool {
	if amount <= 0 {
		return false
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.canCreditLocked(amount)
}

func (b *Balance) canDeductFrozen(amount Amount) bool {
	if amount <= 0 {
		return false
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.frozen >= amount
}

func (b *Balance) canCreditLocked(amount Amount) bool {
	return b.available <= math.MaxInt64-amount
}

func (b *Balance) restoreFrozen(amount Amount) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.frozen += amount
	b.updatedAt = time.Now().UnixMilli()
}

func (b *Balance) revertCredit(amount Amount) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.available -= amount
	b.updatedAt = time.Now().UnixMilli()
}

func (s BalanceSnapshot) Total() Amount {
	return s.Available + s.Frozen
}

type EntryKind string

const (
	EntryDeposit          EntryKind = "DEPOSIT"
	EntryWithdrawal       EntryKind = "WITHDRAWAL"
	EntryReserve          EntryKind = "RESERVE"
	EntryRelease          EntryKind = "RELEASE"
	EntrySettlementDebit  EntryKind = "SETTLEMENT_DEBIT"
	EntrySettlementCredit EntryKind = "SETTLEMENT_CREDIT"
)

type LedgerEntry struct {
	ID             int64
	Reference      string
	ReservationID  string
	Kind           EntryKind
	UserID         int64
	Currency       string
	AvailableDelta Amount
	FrozenDelta    Amount
	CreatedAt      int64
}

type TradeSettlement struct {
	Reference               string
	BuyerUserID             int64
	SellerUserID            int64
	BuyerQuoteReservationID string
	SellerBaseReservationID string
	BaseCurrency            string
	QuoteCurrency           string
	BaseAmount              Amount
	QuoteAmount             Amount
}

var (
	ErrAccountNotFound          = errors.New("account not found")
	ErrInvalidUserID            = errors.New("user id must be positive")
	ErrInvalidCurrency          = errors.New("invalid currency")
	ErrInvalidAmount            = errors.New("amount must be positive")
	ErrAmountOverflow           = errors.New("balance overflow")
	ErrInsufficientFunds        = errors.New("insufficient available balance")
	ErrInsufficientFrozen       = errors.New("insufficient frozen balance")
	ErrInvalidReservation       = errors.New("reservation id is required")
	ErrInvalidReference         = errors.New("settlement reference is required")
	ErrReservationNotFound      = errors.New("reservation not found")
	ErrReservationConflict      = errors.New("reservation already exists with different terms")
	ErrSettlementNotFound       = errors.New("settlement not found")
	ErrSettlementConflict       = errors.New("settlement reference already exists with different terms")
	ErrOperationNotFound        = errors.New("account operation not found")
	ErrOperationConflict        = errors.New("account operation already exists with different terms")
	ErrMutationBatchStopped     = errors.New("account mutation batch stopped after an earlier error")
	ErrMutationBatchUnsupported = errors.New("account mutation batch contains an unsupported mutation")
)
