package account

import "context"

// Store owns account state mutation. Implementations may be in-memory or
// transactional SQL, but the domain service never depends on a database type.
type Store interface {
	EnsureAccount(ctx context.Context, userID int64, currency string, updatedAt int64) (Balance, error)
	Deposit(ctx context.Context, userID int64, currency string, amount Amount, createdAt int64) (Balance, error)
	Balance(ctx context.Context, userID int64, currency string) (Balance, error)
	ListBalances(ctx context.Context, userID int64) ([]Balance, error)
	Reserve(ctx context.Context, reservationID string, userID int64, currency string, amount Amount, createdAt int64) error
	ReleaseReservation(ctx context.Context, reservationID string, createdAt int64) (Amount, error)
	SettleReservation(ctx context.Context, reference, reservationID string, toUserID int64, amount Amount, createdAt int64) error
	Ledger(ctx context.Context) ([]LedgerEntry, error)
}
