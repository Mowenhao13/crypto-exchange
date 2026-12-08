package durable

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
)

const operationVersion = 1

type operationKind uint8

const (
	operationEnsureAccount operationKind = iota + 1
	operationEnsureAccounts
	operationCreditDeposit
	operationReserve
	operationReleaseReservation
	operationSettleWithdrawal
	operationReleaseWithdrawal
	operationSettleReservation
	operationSettleTrade
	operationReserveBatch
	operationReleaseReservations
	operationSettleTrades
)

type operation struct {
	Version int           `json:"version"`
	Kind    operationKind `json:"kind"`

	UserID        int64          `json:"user_id,omitempty"`
	Currency      string         `json:"currency,omitempty"`
	Currencies    []string       `json:"currencies,omitempty"`
	Reference     string         `json:"reference,omitempty"`
	ReservationID string         `json:"reservation_id,omitempty"`
	ToUserID      int64          `json:"to_user_id,omitempty"`
	Amount        account.Amount `json:"amount,omitempty"`
	UpdatedAt     int64          `json:"updated_at,omitempty"`
	CreatedAt     int64          `json:"created_at,omitempty"`

	Reservation           account.ReservationRequest   `json:"reservation,omitempty"`
	Reservations          []account.ReservationRequest `json:"reservations,omitempty"`
	ReleaseReservationIDs []string                     `json:"release_reservation_ids,omitempty"`
	Settlement            account.TradeSettlement      `json:"settlement,omitempty"`
	Settlements           []account.TradeSettlement    `json:"settlements,omitempty"`
}

type batchErrors []error

type releaseBatchResult struct {
	Amounts []account.Amount
	Errors  []error
}

func encodeOperation(op operation) ([]byte, error) {
	op.Version = operationVersion
	payload, err := json.Marshal(op)
	if err != nil {
		return nil, fmt.Errorf("account durable: encode operation: %w", err)
	}
	return payload, nil
}

func decodeOperation(payload []byte) (operation, error) {
	var op operation
	if err := json.Unmarshal(payload, &op); err != nil {
		return operation{}, fmt.Errorf("account durable: decode operation: %w", err)
	}
	if op.Version != operationVersion {
		return operation{}, fmt.Errorf(
			"account durable: unsupported operation version %d",
			op.Version,
		)
	}
	if op.Kind < operationEnsureAccount || op.Kind > operationSettleTrades {
		return operation{}, fmt.Errorf("account durable: unsupported operation kind %d", op.Kind)
	}
	return op, nil
}

func (op operation) applyMemory(
	ctx context.Context,
	store *account.MemoryStore,
) (any, error) {
	return op.apply(ctx, store)
}

func (op operation) applyProjection(ctx context.Context, store account.Store) error {
	value, err := op.apply(ctx, store)
	if err != nil {
		if account.IsDomainError(err) {
			return nil
		}
		return err
	}
	switch result := value.(type) {
	case batchErrors:
		for _, requestErr := range result {
			if requestErr != nil && !account.IsDomainError(requestErr) {
				return requestErr
			}
		}
	case releaseBatchResult:
		for _, requestErr := range result.Errors {
			if requestErr != nil && !account.IsDomainError(requestErr) {
				return requestErr
			}
		}
	}
	return nil
}

func (op operation) apply(ctx context.Context, store account.Store) (any, error) {
	switch op.Kind {
	case operationEnsureAccount:
		balance, err := store.EnsureAccount(ctx, op.UserID, op.Currency, op.UpdatedAt)
		return balance, err
	case operationEnsureAccounts:
		balances, err := ensureAccounts(ctx, store, op.UserID, op.Currencies, op.UpdatedAt)
		return balances, err
	case operationCreditDeposit:
		balance, err := store.CreditDeposit(
			ctx,
			op.Reference,
			op.UserID,
			op.Currency,
			op.Amount,
			op.CreatedAt,
		)
		return balance, err
	case operationReserve:
		err := store.Reserve(
			ctx,
			op.ReservationID,
			op.UserID,
			op.Currency,
			op.Amount,
			op.CreatedAt,
		)
		return nil, err
	case operationReleaseReservation:
		amount, err := store.ReleaseReservation(ctx, op.ReservationID, op.CreatedAt)
		return amount, err
	case operationSettleWithdrawal:
		err := store.SettleWithdrawal(ctx, op.Reference, op.ReservationID, op.CreatedAt)
		return nil, err
	case operationReleaseWithdrawal:
		err := store.ReleaseWithdrawal(ctx, op.Reference, op.ReservationID, op.CreatedAt)
		return nil, err
	case operationSettleReservation:
		err := store.SettleReservation(
			ctx,
			op.Reference,
			op.ReservationID,
			op.ToUserID,
			op.Amount,
			op.CreatedAt,
		)
		return nil, err
	case operationSettleTrade:
		err := store.SettleTrade(ctx, op.Settlement, op.CreatedAt)
		return nil, err
	case operationReserveBatch:
		return batchErrors(reserveBatch(
			ctx,
			store,
			op.Reservations,
			op.CreatedAt,
		)), nil
	case operationReleaseReservations:
		amounts, errs := releaseReservations(
			ctx,
			store,
			op.ReleaseReservationIDs,
			op.CreatedAt,
		)
		return releaseBatchResult{Amounts: amounts, Errors: errs}, nil
	case operationSettleTrades:
		err := settleTrades(ctx, store, op.Settlements, op.CreatedAt)
		return nil, err
	default:
		return nil, fmt.Errorf("account durable: unsupported operation kind %d", op.Kind)
	}
}

func ensureAccounts(
	ctx context.Context,
	store account.Store,
	userID int64,
	currencies []string,
	updatedAt int64,
) ([]account.BalanceSnapshot, error) {
	if ensurer, ok := store.(account.MultiAccountEnsurer); ok {
		return ensurer.EnsureAccounts(ctx, userID, currencies, updatedAt)
	}
	balances := make([]account.BalanceSnapshot, 0, len(currencies))
	for _, currency := range currencies {
		balance, err := store.EnsureAccount(ctx, userID, currency, updatedAt)
		if err != nil {
			return nil, err
		}
		balances = append(balances, balance)
	}
	return balances, nil
}

func reserveBatch(
	ctx context.Context,
	store account.Store,
	requests []account.ReservationRequest,
	createdAt int64,
) []error {
	if reserver, ok := store.(account.BatchReserver); ok {
		return reserver.ReserveBatch(ctx, requests, createdAt)
	}
	results := make([]error, len(requests))
	for i, request := range requests {
		results[i] = store.Reserve(
			ctx,
			request.ReservationID,
			request.UserID,
			request.Currency,
			request.Amount,
			createdAt,
		)
	}
	return results
}

func releaseReservations(
	ctx context.Context,
	store account.Store,
	reservationIDs []string,
	createdAt int64,
) ([]account.Amount, []error) {
	if releaser, ok := store.(account.BatchReleaser); ok {
		return releaser.ReleaseReservations(ctx, reservationIDs, createdAt)
	}
	amounts := make([]account.Amount, len(reservationIDs))
	errs := make([]error, len(reservationIDs))
	for i, reservationID := range reservationIDs {
		amounts[i], errs[i] = store.ReleaseReservation(ctx, reservationID, createdAt)
	}
	return amounts, errs
}

func settleTrades(
	ctx context.Context,
	store account.Store,
	settlements []account.TradeSettlement,
	createdAt int64,
) error {
	if settler, ok := store.(account.BatchTradeSettler); ok {
		return settler.SettleTrades(ctx, settlements, createdAt)
	}
	for _, settlement := range settlements {
		if err := store.SettleTrade(ctx, settlement, createdAt); err != nil {
			return err
		}
	}
	return nil
}
