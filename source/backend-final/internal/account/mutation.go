package account

import (
	"context"
	"fmt"
)

const MutationVersion = 1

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
	// ReservationOrderID is the numeric order-reservation fast path. When set,
	// ReservationID is only retained for logs and external compatibility.
	ReservationOrderID uint64 `json:"reservation_order_id,omitempty"`
	ToUserID           int64  `json:"to_user_id,omitempty"`
	Amount             Amount `json:"amount,omitempty"`
	UpdatedAt          int64  `json:"updated_at,omitempty"`
	CreatedAt          int64  `json:"created_at,omitempty"`

	Reservation           ReservationRequest   `json:"reservation,omitempty"`
	Reservations          []ReservationRequest `json:"reservations,omitempty"`
	ReleaseReservationIDs []string             `json:"release_reservation_ids,omitempty"`
	Settlement            TradeSettlement      `json:"settlement,omitempty"`
	Settlements           []TradeSettlement    `json:"settlements,omitempty"`
}

func ValidateAccountOnlyMutation(mutation Mutation) error {
	if mutation.Version != MutationVersion {
		return fmt.Errorf("account: unsupported mutation version %d", mutation.Version)
	}
	switch mutation.Kind {
	case MutationEnsureAccount:
		if mutation.UserID <= 0 || mutation.Currency == "" || mutation.UpdatedAt <= 0 {
			return fmt.Errorf("account: invalid ensure-account mutation")
		}
	case MutationEnsureAccounts:
		if mutation.UserID <= 0 || len(mutation.Currencies) == 0 || mutation.UpdatedAt <= 0 {
			return fmt.Errorf("account: invalid ensure-accounts mutation")
		}
		for _, currency := range mutation.Currencies {
			if currency == "" {
				return fmt.Errorf("account: invalid ensure-accounts mutation")
			}
		}
	case MutationCreditDeposit:
		if mutation.Reference == "" ||
			mutation.UserID <= 0 ||
			mutation.Currency == "" ||
			mutation.Amount <= 0 ||
			mutation.CreatedAt <= 0 {
			return fmt.Errorf("account: invalid deposit mutation")
		}
	case MutationReserve:
		if mutation.ReservationID == "" ||
			mutation.UserID <= 0 ||
			mutation.Currency == "" ||
			mutation.Amount <= 0 ||
			mutation.CreatedAt <= 0 {
			return fmt.Errorf("account: invalid reserve mutation")
		}
	case MutationSettleWithdrawal, MutationReleaseWithdrawal:
		if mutation.Reference == "" || mutation.ReservationID == "" || mutation.CreatedAt <= 0 {
			return fmt.Errorf("account: invalid withdrawal mutation")
		}
	default:
		return fmt.Errorf("account: unsupported account-only mutation kind %d", mutation.Kind)
	}
	return nil
}

type BatchMutationApplier interface {
	ApplyMutations(ctx context.Context, mutations []Mutation) []error
}

// UnifiedTransactionManager applies authoritative command-WAL account effects
// directly to deterministic in-memory state. Begin/Finish bracket one command
// so snapshots cannot capture a partially applied transition.
type UnifiedTransactionManager interface {
	SealBootstrap() error
	BeginUnifiedTransaction(commandIndex uint64) error
	ApplyUnifiedMutation(ctx context.Context, mutation Mutation) error
	ApplyUnifiedMutations(ctx context.Context, mutations []Mutation) []error
	FinishUnifiedTransaction(commandIndex uint64) error
	AbortUnifiedTransaction()
	UnifiedCommandIndex() uint64
}

// PipelinedTransactionManager keeps the global WAL order at prepare/finish
// boundaries while allowing multiple transactions to be in flight. Account
// mutations themselves remain serialized by the underlying deterministic state
// machine; matching can run between Prepare and Finish.
type PipelinedTransactionManager interface {
	EnablePipelinedTransactions()
	BeginPipelinedTransaction(commandIndex uint64) error
	ApplyPipelinedMutation(ctx context.Context, commandIndex uint64, mutation Mutation) error
	ApplyPipelinedMutations(ctx context.Context, mutations []Mutation) []error
	FinishPipelinedTransaction(commandIndex uint64) error
	AbortPipelinedTransaction(commandIndex uint64)
	PreparedCommandIndex() uint64
	UnifiedCommandIndex() uint64
}

// BatchPipelinedTransactionManager lets the ordered coordinator acquire the
// account ordering lock once for a whole committed batch. Implementations must
// preserve the same contiguous-index and snapshot-barrier semantics as the
// scalar methods.
type BatchPipelinedTransactionManager interface {
	BeginPipelinedTransactions(commandIndexes []uint64) error
	FinishPipelinedTransactions(commandIndexes []uint64) error
}

type UnifiedMutationSubmitter func(context.Context, []Mutation) error

// BalanceProjector persists compact net balance snapshots without replaying
// every transient reservation and ledger mutation through the relational store.
type BalanceProjector interface {
	ProjectBalances(ctx context.Context, balances []BalanceSnapshot) error
}
