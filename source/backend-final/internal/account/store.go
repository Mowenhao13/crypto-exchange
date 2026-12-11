package account

import (
	"context"
	"errors"
)

// Store owns account state mutation. Implementations may be in-memory or
// transactional SQL, but the domain service never depends on a database type.
type Store interface {
	EnsureAccount(ctx context.Context, userID int64, currency string, updatedAt int64) (BalanceSnapshot, error)
	CreditDeposit(
		ctx context.Context,
		reference string,
		userID int64,
		currency string,
		amount Amount,
		createdAt int64,
	) (BalanceSnapshot, error)
	Balance(ctx context.Context, userID int64, currency string) (BalanceSnapshot, error)
	ListBalances(ctx context.Context, userID int64) ([]BalanceSnapshot, error)
	Reserve(ctx context.Context, reservationID string, userID int64, currency string, amount Amount, createdAt int64) error
	ReleaseReservation(ctx context.Context, reservationID string, createdAt int64) (Amount, error)
	SettleWithdrawal(ctx context.Context, reference, reservationID string, createdAt int64) error
	ReleaseWithdrawal(ctx context.Context, reference, reservationID string, createdAt int64) error
	SettleReservation(ctx context.Context, reference, reservationID string, toUserID int64, amount Amount, createdAt int64) error
	SettleTrade(ctx context.Context, settlement TradeSettlement, createdAt int64) error
	Ledger(ctx context.Context) ([]LedgerEntry, error)
}

// RuntimeStats is the low-cardinality account execution telemetry exposed by
// stores that serialize state mutations. Stores without an execution queue may
// return zero values.
type RuntimeStats struct {
	QueueDepth           int64
	QueueCapacity        int64
	QueuedTotal          uint64
	CanceledTotal        uint64
	RejectedTotal        uint64
	Batches              uint64
	Commands             uint64
	DomainErrors         uint64
	FailedBatches        uint64
	MaxBatch             uint64
	BatchDurationNS      uint64
	MaxBatchDurationNS   uint64
	LastBatchUnix        int64
	DurableIndex         uint64
	ProjectionIndex      uint64
	ProjectionLag        uint64
	ProjectionLagSeconds float64
	SnapshotIndex        uint64
	UnifiedCommandIndex  uint64
	ProjectionErrors     uint64
}

// StatsProvider is implemented by account stores that can report queue and
// batch execution metrics without exposing MySQL-specific types.
type StatsProvider interface {
	AccountStats() RuntimeStats
}

type SnapshotCapturer interface {
	CaptureSnapshot(ctx context.Context) error
}

// MultiAccountEnsurer groups the common "provision both sides of a market"
// operation into one store submission. Callers can fall back to EnsureAccount
// when a custom store does not implement it.
type MultiAccountEnsurer interface {
	EnsureAccounts(
		ctx context.Context,
		userID int64,
		currencies []string,
		updatedAt int64,
	) ([]BalanceSnapshot, error)
}

// ReservationRequest is one ordered balance reservation inside a batch.
type ReservationRequest struct {
	ReservationID string
	UserID        int64
	Currency      string
	Amount        Amount
}

// BatchReserver commits ordered reservations together when the backing store
// supports a single-writer batch transaction.
type BatchReserver interface {
	ReserveBatch(
		ctx context.Context,
		requests []ReservationRequest,
		createdAt int64,
	) []error
}

// OrderReserver uses the numeric order ID directly, avoiding string parsing and
// string-map hashing for the dominant order-reservation path.
type OrderReserver interface {
	ReserveOrder(
		ctx context.Context,
		orderID uint64,
		userID int64,
		currency string,
		amount Amount,
		createdAt int64,
	) error
}

// OrderReservationReleaser is the numeric counterpart to
// ReleaseReservation for order-backed reservations.
type OrderReservationReleaser interface {
	ReleaseReservationOrder(ctx context.Context, orderID uint64, createdAt int64) (Amount, error)
}

// BatchReleaser releases ordered reservation IDs together when the backing
// store supports a single-writer batch transaction.
type BatchReleaser interface {
	ReleaseReservations(
		ctx context.Context,
		reservationIDs []string,
		createdAt int64,
	) ([]Amount, []error)
}

type BatchTradeSettler interface {
	SettleTrades(ctx context.Context, settlements []TradeSettlement, createdAt int64) error
}

// IsDomainError identifies deterministic business rejections that are safe to
// isolate inside a multi-command transaction. Infrastructure errors must abort
// the whole batch so callers cannot observe a partially persisted batch.
func IsDomainError(err error) bool {
	if err == nil {
		return false
	}
	for _, target := range []error{
		ErrAccountNotFound,
		ErrInvalidUserID,
		ErrInvalidCurrency,
		ErrInvalidAmount,
		ErrAmountOverflow,
		ErrInsufficientFunds,
		ErrInsufficientFrozen,
		ErrInvalidReservation,
		ErrInvalidReference,
		ErrReservationNotFound,
		ErrReservationConflict,
		ErrSettlementNotFound,
		ErrSettlementConflict,
		ErrOperationNotFound,
		ErrOperationConflict,
	} {
		if errors.Is(err, target) {
			return true
		}
	}
	return false
}
