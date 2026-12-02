package funding

import (
	"errors"
)

type Kind string

const (
	KindDeposit    Kind = "DEPOSIT"
	KindWithdrawal Kind = "WITHDRAWAL"
)

type Status string

const (
	StatusPending      Status = "PENDING"
	StatusProcessing   Status = "PROCESSING"
	StatusApplying     Status = "APPLYING"
	StatusCompensating Status = "COMPENSATING"
	StatusCompleted    Status = "COMPLETED"
	StatusFailed       Status = "FAILED"
)

func (s Status) Terminal() bool {
	return s == StatusCompleted || s == StatusFailed
}

type Request struct {
	ID                string
	Kind              Kind
	UserID            int64
	Currency          string
	Amount            int64
	Network           string
	Destination       string
	IdempotencyKey    string
	Status            Status
	Provider          string
	ProviderReference string
	FailureReason     string
	CreatedAt         int64
	UpdatedAt         int64
}

type Event struct {
	ID         int64
	RequestID  string
	FromStatus Status
	ToStatus   Status
	Reason     string
	CreatedAt  int64
}

type DepositInput struct {
	UserID         int64
	Currency       string
	Amount         int64
	Network        string
	IdempotencyKey string
}

type WithdrawalInput struct {
	UserID         int64
	Currency       string
	Amount         int64
	Network        string
	Destination    string
	IdempotencyKey string
}

type ProcessReport struct {
	Processed int
	Failed    int
}

var (
	ErrNotFound            = errors.New("funding request not found")
	ErrAlreadyExists       = errors.New("funding request already exists")
	ErrConcurrentUpdate    = errors.New("funding request changed concurrently")
	ErrInvalidTransition   = errors.New("invalid funding status transition")
	ErrInvalidKind         = errors.New("invalid funding kind")
	ErrInvalidStatus       = errors.New("invalid funding status")
	ErrInvalidUserID       = errors.New("user id must be positive")
	ErrInvalidCurrency     = errors.New("invalid currency")
	ErrInvalidAmount       = errors.New("amount must be positive")
	ErrInvalidNetwork      = errors.New("invalid network")
	ErrInvalidDestination  = errors.New("withdrawal destination is required")
	ErrInvalidIdempotency  = errors.New("invalid idempotency key")
	ErrIdempotencyRequired = errors.New("idempotency key is required")
	ErrIdempotencyConflict = errors.New("idempotency key already exists with different terms")
	ErrProviderMismatch    = errors.New("funding request belongs to a different custody provider")
	ErrCustodyUnavailable  = errors.New("custody provider unavailable")
	ErrCustodyResult       = errors.New("invalid custody result")
	ErrTransitionLimit     = errors.New("funding transition limit exceeded")
)

func ValidTransition(kind Kind, from, to Status) bool {
	switch from {
	case StatusPending:
		return to == StatusProcessing || to == StatusFailed
	case StatusProcessing:
		switch to {
		case StatusApplying:
			return true
		case StatusCompensating:
			return kind == KindWithdrawal
		case StatusFailed:
			return kind == KindDeposit
		}
	case StatusApplying:
		return to == StatusCompleted
	case StatusCompensating:
		return to == StatusFailed
	}
	return false
}

func (r Request) SameTerms(other Request) bool {
	return r.Kind == other.Kind &&
		r.UserID == other.UserID &&
		r.Currency == other.Currency &&
		r.Amount == other.Amount &&
		r.Network == other.Network &&
		r.Destination == other.Destination
}
