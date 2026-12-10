package httpapi

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/clearing"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/command"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/sequencer"
)

type unifiedAccountApplier struct {
	accounts *account.Service
	books    map[Market]*engine.Orderbook
}

func newUnifiedAccountApplier(
	accounts *account.Service,
	books map[Market]*engine.Orderbook,
) (*unifiedAccountApplier, error) {
	if accounts == nil {
		return nil, errors.New("gateway: unified command WAL requires accounts")
	}
	if _, ok := accounts.UnifiedTransactions(); !ok {
		return nil, errors.New("gateway: account store does not support unified transactions")
	}
	return &unifiedAccountApplier{accounts: accounts, books: books}, nil
}

func (a *unifiedAccountApplier) Prepare(
	ctx context.Context,
	commandIndex uint64,
	tx command.Transaction,
) error {
	manager, _ := a.accounts.UnifiedTransactions()
	if err := manager.BeginUnifiedTransaction(commandIndex); err != nil {
		return err
	}
	if tx.Reservation == nil {
		return nil
	}
	errorsByMutation := manager.ApplyUnifiedMutations(ctx, []account.Mutation{{
		Kind:          account.MutationReserve,
		UserID:        tx.Reservation.UserID,
		Currency:      tx.Reservation.Currency,
		ReservationID: tx.Reservation.ReservationID,
		Amount:        account.Amount(tx.Reservation.Amount),
		CreatedAt:     tx.Reservation.CreatedAt,
	}})
	if len(errorsByMutation) == 0 || errorsByMutation[0] == nil {
		return nil
	}
	err := errorsByMutation[0]
	if account.IsDomainError(err) {
		if finishErr := manager.FinishUnifiedTransaction(commandIndex); finishErr != nil {
			return finishErr
		}
		return err
	}
	manager.AbortUnifiedTransaction()
	return err
}

func (a *unifiedAccountApplier) Finalize(
	ctx context.Context,
	commandIndex uint64,
	tx command.Transaction,
	trades []engine.TradeEvent,
	commandErr error,
) error {
	manager, _ := a.accounts.UnifiedTransactions()
	cmd := tx.Command
	mutations := make([]account.Mutation, 0, 2)
	if len(trades) > 0 {
		settlements, err := clearing.BuildTradeSettlements(
			cmd.Market,
			cmd.QtyScale,
			cmd.QuoteScale,
			trades,
		)
		if err != nil {
			manager.AbortUnifiedTransaction()
			return err
		}
		mutations = append(mutations, account.Mutation{
			Kind:        account.MutationSettleTrades,
			Settlements: settlements,
			CreatedAt:   unifiedMutationTime(cmd.Timestamp),
		})
	}
	if reservationID := a.releaseReservationID(tx, trades, commandErr); reservationID != "" {
		mutations = append(mutations, account.Mutation{
			Kind:          account.MutationReleaseReservation,
			ReservationID: reservationID,
			CreatedAt:     unifiedMutationTime(cmd.Timestamp),
		})
	}
	if len(mutations) > 0 {
		mutationErrors := manager.ApplyUnifiedMutations(ctx, mutations)
		for _, err := range mutationErrors {
			if err == nil ||
				errors.Is(err, account.ErrReservationNotFound) ||
				errors.Is(err, account.ErrOperationNotFound) {
				continue
			}
			manager.AbortUnifiedTransaction()
			return fmt.Errorf("gateway: unified account finalize: %w", err)
		}
	}
	if err := manager.FinishUnifiedTransaction(commandIndex); err != nil {
		return fmt.Errorf("gateway: finish unified account transaction: %w", err)
	}
	return nil
}

func (a *unifiedAccountApplier) releaseReservationID(
	tx command.Transaction,
	trades []engine.TradeEvent,
	commandErr error,
) string {
	cmd := tx.Command
	if cmd.Kind == command.KindCancel {
		if commandErr != nil {
			return ""
		}
		return clearing.OrderReservationID(cmd.OrderID)
	}
	if tx.Reservation == nil {
		return ""
	}
	if commandErr != nil {
		return tx.Reservation.ReservationID
	}
	for _, trade := range trades {
		if trade.BidOrder.ID == cmd.OrderID &&
			trade.BidOrder.Status == engine.OrderStatusFilled {
			return ""
		}
		if trade.AskOrder.ID == cmd.OrderID &&
			trade.AskOrder.Status == engine.OrderStatusFilled {
			return ""
		}
	}
	book := a.books[Market(cmd.Market)]
	if book == nil {
		return tx.Reservation.ReservationID
	}
	if _, open := book.OpenOrder(cmd.OrderID); !open {
		return tx.Reservation.ReservationID
	}
	return ""
}

func unifiedMutationTime(timestamp int64) int64 {
	if timestamp <= 0 {
		return time.Now().UnixMilli()
	}
	return timestamp / int64(time.Millisecond)
}

var _ sequencer.TransactionApplier = (*unifiedAccountApplier)(nil)
