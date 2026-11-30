package account

import "errors"

type Amount int64

type Balance struct {
	UserID    int64
	Currency  string
	Available Amount
	Frozen    Amount
	UpdatedAt int64
}

func (b Balance) Total() Amount {
	return b.Available + b.Frozen
}

type EntryKind string

const (
	EntryDeposit          EntryKind = "DEPOSIT"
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

var (
	ErrAccountNotFound     = errors.New("account not found")
	ErrInvalidUserID       = errors.New("user id must be positive")
	ErrInvalidCurrency     = errors.New("invalid currency")
	ErrInvalidAmount       = errors.New("amount must be positive")
	ErrAmountOverflow      = errors.New("balance overflow")
	ErrInsufficientFunds   = errors.New("insufficient available balance")
	ErrInvalidReservation  = errors.New("reservation id is required")
	ErrInvalidReference    = errors.New("settlement reference is required")
	ErrReservationNotFound = errors.New("reservation not found")
	ErrReservationConflict = errors.New("reservation already exists with different terms")
	ErrSettlementConflict  = errors.New("settlement reference already exists with different terms")
)
