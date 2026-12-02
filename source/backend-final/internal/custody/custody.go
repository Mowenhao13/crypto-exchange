package custody

import (
	"context"
	"errors"
)

type Operation string

const (
	OperationDeposit    Operation = "DEPOSIT"
	OperationWithdrawal Operation = "WITHDRAWAL"
)

type State string

const (
	StatePending   State = "PENDING"
	StateCompleted State = "COMPLETED"
	StateFailed    State = "FAILED"
)

func (s State) Valid() bool {
	switch s {
	case StatePending, StateCompleted, StateFailed:
		return true
	default:
		return false
	}
}

type Request struct {
	RequestID   string
	Operation   Operation
	UserID      int64
	Currency    string
	Amount      int64
	Network     string
	Destination string
}

type Result struct {
	State             State
	ProviderReference string
	FailureReason     string
}

// Adapter is the replaceable boundary around a custody provider. Submit and
// Status must be idempotent for a given RequestID and ProviderReference.
type Adapter interface {
	Name() string
	Submit(ctx context.Context, request Request) (Result, error)
	Status(ctx context.Context, request Request, providerReference string) (Result, error)
}

var ErrRequestNotFound = errors.New("custody request not found")
