package account

import "context"

type MutationKind uint8

const (
	MutationEnsureAccount MutationKind = iota + 1
	MutationEnsureAccounts
	MutationCreditDeposit
	MutationReserve
	MutationReleaseReservation
	MutationSettleWithdrawal
	MutationReleaseWithdrawal
	MutationSettleReservation
	MutationSettleTrade
	MutationReserveBatch
	MutationReleaseReservations
	MutationSettleTrades
)

type Mutation struct {
	Version int          `json:"version"`
	Kind    MutationKind `json:"kind"`

	UserID        int64    `json:"user_id,omitempty"`
	Currency      string   `json:"currency,omitempty"`
	Currencies    []string `json:"currencies,omitempty"`
	Reference     string   `json:"reference,omitempty"`
	ReservationID string   `json:"reservation_id,omitempty"`
	ToUserID      int64    `json:"to_user_id,omitempty"`
	Amount        Amount   `json:"amount,omitempty"`
	UpdatedAt     int64    `json:"updated_at,omitempty"`
	CreatedAt     int64    `json:"created_at,omitempty"`

	Reservation           ReservationRequest   `json:"reservation,omitempty"`
	Reservations          []ReservationRequest `json:"reservations,omitempty"`
	ReleaseReservationIDs []string             `json:"release_reservation_ids,omitempty"`
	Settlement            TradeSettlement      `json:"settlement,omitempty"`
	Settlements           []TradeSettlement    `json:"settlements,omitempty"`
}

type BatchMutationApplier interface {
	ApplyMutations(ctx context.Context, mutations []Mutation) []error
}

// BalanceProjector persists compact net balance snapshots without replaying
// every transient reservation and ledger mutation through the relational store.
type BalanceProjector interface {
	ProjectBalances(ctx context.Context, balances []BalanceSnapshot) error
}
