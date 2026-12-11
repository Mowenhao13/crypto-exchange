package httpapi

import (
	"context"
	"encoding/json"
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
	accounts            *account.Service
	books               map[Market]*engine.Orderbook
	publishBalance      func(account.BalanceSnapshot)
	waitTradeProjection func(context.Context, engine.Event) error
	pipeline            account.PipelinedTransactionManager

	// The sequencer calls the staged methods from one ordered coordinator.
	// These scratch slices bound batch bookkeeping allocations without sharing
	// state with parallel market workers.
	prepareMutations  []account.Mutation
	preparePositions  []int
	prepareErrors     []error
	finalizeMutations []account.Mutation
	finalizePositions []int
	finalizeErrors    []error
	settlementsBy     [][]account.TradeSettlement
}

func newUnifiedAccountApplier(
	accounts *account.Service,
	books map[Market]*engine.Orderbook,
	publishBalance func(account.BalanceSnapshot),
	waitTradeProjection func(context.Context, engine.Event) error,
) (*unifiedAccountApplier, error) {
	if accounts == nil {
		return nil, errors.New("gateway: unified command WAL requires accounts")
	}
	if _, ok := accounts.UnifiedTransactions(); !ok {
		return nil, errors.New("gateway: account store does not support unified transactions")
	}
	return &unifiedAccountApplier{
		accounts:            accounts,
		books:               books,
		publishBalance:      publishBalance,
		waitTradeProjection: waitTradeProjection,
	}, nil
}

func (a *unifiedAccountApplier) EnablePipelinedTransactions() bool {
	manager, ok := a.accounts.PipelinedTransactions()
	if !ok {
		return false
	}
	manager.EnablePipelinedTransactions()
	a.pipeline = manager
	return true
}

func (a *unifiedAccountApplier) Prepare(
	ctx context.Context,
	commandIndex uint64,
	tx command.Transaction,
) error {
	manager, _ := a.accounts.UnifiedTransactions()
	var accountMutations []account.Mutation
	if command.IsAccountOnlyTransaction(tx) {
		var err error
		accountMutations, err = decodeUnifiedAccountEffects(tx.AccountEffects)
		if err != nil {
			return err
		}
	}
	if err := manager.BeginUnifiedTransaction(commandIndex); err != nil {
		return err
	}
	if len(accountMutations) > 0 {
		err := manager.ApplyUnifiedMutation(ctx, accountMutations[0])
		if err == nil {
			return nil
		}
		if account.IsDomainError(err) {
			if finishErr := manager.FinishUnifiedTransaction(commandIndex); finishErr != nil {
				return finishErr
			}
			return sequencer.MarkTransactionDomainError(err)
		}
		manager.AbortUnifiedTransaction()
		return fmt.Errorf("gateway: unified account mutation: %w", err)
	}
	if tx.Reservation == nil {
		return nil
	}
	err := manager.ApplyUnifiedMutation(ctx, account.Mutation{
		Kind:               account.MutationReserve,
		UserID:             tx.Reservation.UserID,
		Currency:           tx.Reservation.Currency,
		ReservationOrderID: tx.Reservation.OrderID,
		ReservationID:      tx.Reservation.ReservationID,
		Amount:             account.Amount(tx.Reservation.Amount),
		CreatedAt:          tx.Reservation.CreatedAt,
	})
	if err == nil {
		return nil
	}
	if account.IsDomainError(err) {
		if finishErr := manager.FinishUnifiedTransaction(commandIndex); finishErr != nil {
			return finishErr
		}
		return sequencer.MarkTransactionDomainError(err)
	}
	manager.AbortUnifiedTransaction()
	return err
}

// PrepareStages batches market reservation mutations while keeping account-only
// effects in WAL order. Uncached positions after a domain failure are marked
// with account.ErrMutationBatchStopped.
func (a *unifiedAccountApplier) PrepareStages(
	ctx context.Context,
	indexes []uint64,
	txs []command.Transaction,
) []error {
	errs := a.prepareErrors
	if cap(errs) < len(txs) {
		errs = make([]error, len(txs))
	} else {
		errs = errs[:len(txs)]
	}
	clear(errs)
	a.prepareErrors = errs
	manager := a.pipeline
	if manager == nil {
		for i := range errs {
			errs[i] = errors.New("gateway: pipelined unified account transactions are unavailable")
		}
		return errs
	}
	if err := beginPipelinedTransactions(manager, indexes); err != nil {
		for i := range errs {
			errs[i] = fmt.Errorf("gateway: begin pipelined account transactions: %w", err)
		}
		return errs
	}

	clear(a.prepareMutations)
	a.prepareMutations = a.prepareMutations[:0]
	a.preparePositions = a.preparePositions[:0]
	for i, tx := range txs {
		if command.IsAccountOnlyTransaction(tx) {
			accountMutations, err := decodeUnifiedAccountEffects(tx.AccountEffects)
			if err != nil {
				errs[i] = err
				break
			}
			if len(accountMutations) == 0 {
				continue
			}
			if err := manager.ApplyPipelinedMutation(ctx, indexes[i], accountMutations[0]); err != nil {
				if account.IsDomainError(err) {
					errs[i] = sequencer.MarkTransactionDomainError(err)
				} else {
					errs[i] = fmt.Errorf("gateway: pipelined account prepare: %w", err)
				}
				break
			}
			continue
		}
		if tx.Reservation == nil {
			continue
		}
		a.prepareMutations = append(a.prepareMutations, account.Mutation{
			Kind:               account.MutationReserve,
			UserID:             tx.Reservation.UserID,
			Currency:           tx.Reservation.Currency,
			ReservationOrderID: tx.Reservation.OrderID,
			ReservationID:      tx.Reservation.ReservationID,
			Amount:             account.Amount(tx.Reservation.Amount),
			CreatedAt:          tx.Reservation.CreatedAt,
		})
		a.preparePositions = append(a.preparePositions, i)
	}
	if len(a.prepareMutations) > 0 {
		batchErrors := manager.ApplyPipelinedMutations(ctx, a.prepareMutations)
		for i, err := range batchErrors {
			if err == nil {
				continue
			}
			position := a.preparePositions[i]
			if account.IsDomainError(err) {
				errs[position] = sequencer.MarkTransactionDomainError(err)
			} else {
				errs[position] = fmt.Errorf("gateway: pipelined account prepare: %w", err)
			}
			break
		}
		clear(a.prepareMutations)
		a.prepareMutations = a.prepareMutations[:0]
	}
	stopped := false
	for i := range errs {
		if errs[i] != nil {
			stopped = true
			continue
		}
		if stopped {
			errs[i] = account.ErrMutationBatchStopped
		}
	}
	return errs
}

// FinalizeStages batches settlement and release mutations for all prepared
// commands and then advances account indexes in WAL order.
func (a *unifiedAccountApplier) FinalizeStages(
	ctx context.Context,
	indexes []uint64,
	txs []command.Transaction,
	results []sequencer.StagedMatchResult,
) []error {
	errs := a.finalizeErrors
	if cap(errs) < len(txs) {
		errs = make([]error, len(txs))
	} else {
		errs = errs[:len(txs)]
	}
	clear(errs)
	a.finalizeErrors = errs
	manager := a.pipeline
	if manager == nil {
		for i := range errs {
			errs[i] = errors.New("gateway: pipelined unified account transactions are unavailable")
		}
		return errs
	}

	settlementsBy := a.settlementsBy
	if cap(settlementsBy) < len(txs) {
		settlementsBy = make([][]account.TradeSettlement, len(txs))
	} else {
		settlementsBy = settlementsBy[:len(txs)]
	}
	clear(settlementsBy)
	a.settlementsBy = settlementsBy
	clear(a.finalizeMutations)
	a.finalizeMutations = a.finalizeMutations[:0]
	a.finalizePositions = a.finalizePositions[:0]
	for i, tx := range txs {
		if command.IsAccountOnlyTransaction(tx) {
			continue
		}
		if len(results[i].Trades) > 0 {
			settlements, err := clearing.BuildTradeSettlements(
				tx.Command.Market,
				tx.Command.QtyScale,
				tx.Command.QuoteScale,
				results[i].Trades,
			)
			if err != nil {
				errs[i] = err
				break
			}
			settlementsBy[i] = settlements
			a.finalizeMutations = append(a.finalizeMutations, account.Mutation{
				Kind:        account.MutationSettleTrades,
				Settlements: settlements,
				CreatedAt:   unifiedMutationTime(tx.Command.Timestamp),
			})
			a.finalizePositions = append(a.finalizePositions, i)
		}
		if release := a.releaseReservationRefObserved(
			tx,
			results[i].Trades,
			results[i].Err,
			results[i].OrderOpen,
			results[i].OrderStateKnown,
		); release.set() {
			a.finalizeMutations = append(a.finalizeMutations, account.Mutation{
				Kind:               account.MutationReleaseReservation,
				ReservationID:      release.id,
				ReservationOrderID: release.orderID,
				CreatedAt:          unifiedMutationTime(tx.Command.Timestamp),
			})
			a.finalizePositions = append(a.finalizePositions, i)
		}
	}
	if len(a.finalizeMutations) > 0 {
		batchErrors := manager.ApplyPipelinedMutations(ctx, a.finalizeMutations)
		for i, err := range batchErrors {
			if err == nil ||
				errors.Is(err, account.ErrReservationNotFound) ||
				errors.Is(err, account.ErrOperationNotFound) {
				continue
			}
			position := a.finalizePositions[i]
			errs[position] = fmt.Errorf("gateway: pipelined account finalize: %w", err)
			break
		}
	}
	for i := range errs {
		if errs[i] != nil {
			for j := i; j < len(txs); j++ {
				manager.AbortPipelinedTransaction(indexes[j])
			}
			clear(a.finalizeMutations)
			a.finalizeMutations = a.finalizeMutations[:0]
			return errs
		}
	}
	if err := finishPipelinedTransactions(manager, indexes); err != nil {
		for i := range errs {
			errs[i] = fmt.Errorf("gateway: finish pipelined account transaction: %w", err)
		}
		clear(a.finalizeMutations)
		a.finalizeMutations = a.finalizeMutations[:0]
		return errs
	}
	clear(a.finalizeMutations)
	a.finalizeMutations = a.finalizeMutations[:0]
	for i, tx := range txs {
		var mutations []account.Mutation
		if command.IsAccountOnlyTransaction(tx) {
			mutations, _ = decodeUnifiedAccountEffects(tx.AccountEffects)
		}
		a.publishBalances(ctx, tx, mutations, settlementsBy[i], results[i].Trades)
	}
	clear(settlementsBy)
	return errs
}

func beginPipelinedTransactions(
	manager account.PipelinedTransactionManager,
	indexes []uint64,
) error {
	if batch, ok := manager.(account.BatchPipelinedTransactionManager); ok {
		return batch.BeginPipelinedTransactions(indexes)
	}
	for _, index := range indexes {
		if err := manager.BeginPipelinedTransaction(index); err != nil {
			return err
		}
	}
	return nil
}

func finishPipelinedTransactions(
	manager account.PipelinedTransactionManager,
	indexes []uint64,
) error {
	if batch, ok := manager.(account.BatchPipelinedTransactionManager); ok {
		return batch.FinishPipelinedTransactions(indexes)
	}
	for _, index := range indexes {
		if err := manager.FinishPipelinedTransaction(index); err != nil {
			return err
		}
	}
	return nil
}

// PrepareStage begins an account transaction and applies reservation/deposit
// effects without waiting for the command's market match. The sequencer calls
// it in WAL order and may keep multiple staged transactions in flight.
func (a *unifiedAccountApplier) PrepareStage(
	ctx context.Context,
	commandIndex uint64,
	tx command.Transaction,
) error {
	manager := a.pipeline
	if manager == nil {
		return errors.New("gateway: pipelined unified account transactions are unavailable")
	}
	var accountMutations []account.Mutation
	if command.IsAccountOnlyTransaction(tx) {
		var err error
		accountMutations, err = decodeUnifiedAccountEffects(tx.AccountEffects)
		if err != nil {
			return err
		}
	}
	if err := manager.BeginPipelinedTransaction(commandIndex); err != nil {
		return err
	}
	if len(accountMutations) > 0 {
		err := manager.ApplyPipelinedMutation(ctx, commandIndex, accountMutations[0])
		if err == nil {
			return nil
		}
		if account.IsDomainError(err) {
			return sequencer.MarkTransactionDomainError(err)
		}
		manager.AbortPipelinedTransaction(commandIndex)
		return fmt.Errorf("gateway: pipelined account prepare: %w", err)
	}
	if tx.Reservation == nil {
		return nil
	}
	err := manager.ApplyPipelinedMutation(ctx, commandIndex, account.Mutation{
		Kind:               account.MutationReserve,
		UserID:             tx.Reservation.UserID,
		Currency:           tx.Reservation.Currency,
		ReservationOrderID: tx.Reservation.OrderID,
		ReservationID:      tx.Reservation.ReservationID,
		Amount:             account.Amount(tx.Reservation.Amount),
		CreatedAt:          tx.Reservation.CreatedAt,
	})
	if err == nil {
		return nil
	}
	if account.IsDomainError(err) {
		return sequencer.MarkTransactionDomainError(err)
	}
	manager.AbortPipelinedTransaction(commandIndex)
	return fmt.Errorf("gateway: pipelined account prepare: %w", err)
}

// FinalizeStage applies settlement/release effects in global finish order and
// releases the account snapshot barrier for the command.
func (a *unifiedAccountApplier) FinalizeStage(
	ctx context.Context,
	commandIndex uint64,
	tx command.Transaction,
	trades []engine.TradeEvent,
	commandErr error,
	orderOpen bool,
	orderStateKnown bool,
) error {
	manager := a.pipeline
	if manager == nil {
		return errors.New("gateway: pipelined unified account transactions are unavailable")
	}
	if command.IsAccountOnlyTransaction(tx) {
		mutations, err := decodeUnifiedAccountEffects(tx.AccountEffects)
		if err != nil {
			manager.AbortPipelinedTransaction(commandIndex)
			return err
		}
		if err := manager.FinishPipelinedTransaction(commandIndex); err != nil {
			return fmt.Errorf("gateway: finish pipelined account transaction: %w", err)
		}
		a.publishBalances(ctx, tx, mutations, nil, nil)
		return nil
	}
	cmd := tx.Command
	var mutationBuf [2]account.Mutation
	mutations := mutationBuf[:0]
	var settlements []account.TradeSettlement
	if len(trades) > 0 {
		var err error
		settlements, err = clearing.BuildTradeSettlements(
			cmd.Market,
			cmd.QtyScale,
			cmd.QuoteScale,
			trades,
		)
		if err != nil {
			manager.AbortPipelinedTransaction(commandIndex)
			return err
		}
		mutations = append(mutations, account.Mutation{
			Kind:        account.MutationSettleTrades,
			Settlements: settlements,
			CreatedAt:   unifiedMutationTime(cmd.Timestamp),
		})
	}
	if release := a.releaseReservationRefObserved(
		tx,
		trades,
		commandErr,
		orderOpen,
		orderStateKnown,
	); release.set() {
		mutations = append(mutations, account.Mutation{
			Kind:               account.MutationReleaseReservation,
			ReservationID:      release.id,
			ReservationOrderID: release.orderID,
			CreatedAt:          unifiedMutationTime(cmd.Timestamp),
		})
	}
	for _, mutation := range mutations {
		err := manager.ApplyPipelinedMutation(ctx, commandIndex, mutation)
		if err == nil ||
			errors.Is(err, account.ErrReservationNotFound) ||
			errors.Is(err, account.ErrOperationNotFound) {
			continue
		}
		manager.AbortPipelinedTransaction(commandIndex)
		return fmt.Errorf("gateway: pipelined account finalize: %w", err)
	}
	if err := manager.FinishPipelinedTransaction(commandIndex); err != nil {
		return fmt.Errorf("gateway: finish pipelined account transaction: %w", err)
	}
	a.publishBalances(ctx, tx, mutations, settlements, trades)
	return nil
}

func (a *unifiedAccountApplier) RejectStage(
	ctx context.Context,
	commandIndex uint64,
	tx command.Transaction,
	prepareErr error,
) error {
	manager := a.pipeline
	if manager == nil {
		return prepareErr
	}
	if err := manager.FinishPipelinedTransaction(commandIndex); err != nil {
		return fmt.Errorf("gateway: finish rejected pipelined account transaction: %w", err)
	}
	return sequencer.MarkTransactionDomainError(prepareErr)
}

func (a *unifiedAccountApplier) AbortStage(commandIndex uint64) {
	if a.pipeline != nil {
		a.pipeline.AbortPipelinedTransaction(commandIndex)
	}
}

func (a *unifiedAccountApplier) Finalize(
	ctx context.Context,
	commandIndex uint64,
	tx command.Transaction,
	trades []engine.TradeEvent,
	commandErr error,
) error {
	manager, _ := a.accounts.UnifiedTransactions()
	if command.IsAccountOnlyTransaction(tx) {
		mutations, err := decodeUnifiedAccountEffects(tx.AccountEffects)
		if err != nil {
			manager.AbortUnifiedTransaction()
			return err
		}
		if err := manager.FinishUnifiedTransaction(commandIndex); err != nil {
			return fmt.Errorf("gateway: finish unified account transaction: %w", err)
		}
		a.publishBalances(ctx, tx, mutations, nil, nil)
		return nil
	}
	cmd := tx.Command
	var mutationBuf [2]account.Mutation
	mutations := mutationBuf[:0]
	var settlements []account.TradeSettlement
	if len(trades) > 0 {
		var err error
		settlements, err = clearing.BuildTradeSettlements(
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
	if release := a.releaseReservationRef(tx, trades, commandErr); release.set() {
		mutations = append(mutations, account.Mutation{
			Kind:               account.MutationReleaseReservation,
			ReservationID:      release.id,
			ReservationOrderID: release.orderID,
			CreatedAt:          unifiedMutationTime(cmd.Timestamp),
		})
	}
	for _, mutation := range mutations {
		err := manager.ApplyUnifiedMutation(ctx, mutation)
		if err == nil ||
			errors.Is(err, account.ErrReservationNotFound) ||
			errors.Is(err, account.ErrOperationNotFound) {
			continue
		}
		manager.AbortUnifiedTransaction()
		return fmt.Errorf("gateway: unified account finalize: %w", err)
	}
	if err := manager.FinishUnifiedTransaction(commandIndex); err != nil {
		return fmt.Errorf("gateway: finish unified account transaction: %w", err)
	}
	a.publishBalances(ctx, tx, mutations, settlements, trades)
	return nil
}

type balanceKey struct {
	userID   int64
	currency string
}

func (a *unifiedAccountApplier) publishBalances(
	ctx context.Context,
	tx command.Transaction,
	mutations []account.Mutation,
	settlements []account.TradeSettlement,
	trades []engine.TradeEvent,
) {
	if a.publishBalance == nil {
		return
	}
	if a.waitTradeProjection != nil {
		for _, trade := range trades {
			_ = a.waitTradeProjection(ctx, engine.Event{
				Kind:  engine.EventKindTrade,
				Trade: trade,
			})
		}
	}
	keys := make(map[balanceKey]struct{})
	if tx.Reservation != nil {
		keys[balanceKey{
			userID:   tx.Reservation.UserID,
			currency: tx.Reservation.Currency,
		}] = struct{}{}
	}
	for _, mutation := range mutations {
		switch mutation.Kind {
		case account.MutationEnsureAccount, account.MutationCreditDeposit, account.MutationReserve:
			keys[balanceKey{userID: mutation.UserID, currency: mutation.Currency}] = struct{}{}
		case account.MutationEnsureAccounts:
			for _, currency := range mutation.Currencies {
				keys[balanceKey{userID: mutation.UserID, currency: currency}] = struct{}{}
			}
		}
	}
	for _, settlement := range settlements {
		keys[balanceKey{
			userID:   settlement.BuyerUserID,
			currency: settlement.QuoteCurrency,
		}] = struct{}{}
		keys[balanceKey{
			userID:   settlement.BuyerUserID,
			currency: settlement.BaseCurrency,
		}] = struct{}{}
		keys[balanceKey{
			userID:   settlement.SellerUserID,
			currency: settlement.BaseCurrency,
		}] = struct{}{}
		keys[balanceKey{
			userID:   settlement.SellerUserID,
			currency: settlement.QuoteCurrency,
		}] = struct{}{}
	}
	for key := range keys {
		balance, err := a.accounts.Balance(ctx, key.userID, key.currency)
		if err == nil {
			a.publishBalance(balance)
		}
	}
}

func decodeUnifiedAccountEffects(payload []byte) ([]account.Mutation, error) {
	if len(payload) == 0 {
		return nil, errors.New("gateway: account-only transaction has no effects")
	}
	var mutations []account.Mutation
	if err := json.Unmarshal(payload, &mutations); err != nil {
		return nil, fmt.Errorf("gateway: decode unified account effects: %w", err)
	}
	if len(mutations) != 1 {
		return nil, fmt.Errorf(
			"gateway: account-only transaction requires exactly one mutation, got %d",
			len(mutations),
		)
	}
	for i := range mutations {
		if err := account.ValidateAccountOnlyMutation(mutations[i]); err != nil {
			return nil, err
		}
	}
	return mutations, nil
}

func configureUnifiedAccountMutations(
	accounts *account.Service,
	marketSequencer *sequencer.Sequencer,
) error {
	if accounts == nil {
		return errors.New("gateway: unified account mutations require accounts")
	}
	if marketSequencer == nil {
		return errors.New("gateway: unified account mutations require a sequencer")
	}
	accounts.SetUnifiedMutationSubmitter(func(
		ctx context.Context,
		mutations []account.Mutation,
	) error {
		if len(mutations) != 1 {
			return fmt.Errorf(
				"gateway: unified account submission requires exactly one mutation, got %d",
				len(mutations),
			)
		}
		normalized := append([]account.Mutation(nil), mutations...)
		normalized[0].Version = account.MutationVersion
		if err := account.ValidateAccountOnlyMutation(normalized[0]); err != nil {
			return err
		}
		payload, err := json.Marshal(normalized)
		if err != nil {
			return fmt.Errorf("gateway: encode unified account effects: %w", err)
		}
		results, err := marketSequencer.SubmitTransactions(ctx, []command.Transaction{{
			AccountEffects: payload,
		}})
		if err != nil {
			return err
		}
		if len(results) != 1 {
			return fmt.Errorf(
				"gateway: unified account submission returned %d results",
				len(results),
			)
		}
		return results[0].Err
	})
	return nil
}

type reservationRelease struct {
	id      string
	orderID uint64
}

func (r reservationRelease) set() bool {
	return r.id != "" || r.orderID != 0
}

func reservationReleaseFromEffect(reservation *command.ReservationEffect) reservationRelease {
	if reservation == nil {
		return reservationRelease{}
	}
	return reservationRelease{id: reservation.ReservationID, orderID: reservation.OrderID}
}

func (a *unifiedAccountApplier) releaseReservationRefObserved(
	tx command.Transaction,
	trades []engine.TradeEvent,
	commandErr error,
	orderOpen bool,
	orderStateKnown bool,
) reservationRelease {
	cmd := tx.Command
	if cmd.Kind == command.KindCancel {
		if commandErr != nil {
			return reservationRelease{}
		}
		return reservationRelease{orderID: cmd.OrderID.Uint64()}
	}
	if tx.Reservation == nil {
		return reservationRelease{}
	}
	if commandErr != nil {
		return reservationReleaseFromEffect(tx.Reservation)
	}
	for _, trade := range trades {
		if trade.BidOrder.ID == cmd.OrderID &&
			trade.BidOrder.Status == engine.OrderStatusFilled {
			return reservationRelease{}
		}
		if trade.AskOrder.ID == cmd.OrderID &&
			trade.AskOrder.Status == engine.OrderStatusFilled {
			return reservationRelease{}
		}
	}
	if orderStateKnown {
		if !orderOpen {
			return reservationReleaseFromEffect(tx.Reservation)
		}
		return reservationRelease{}
	}
	book := a.books[Market(cmd.Market)]
	if book == nil {
		return reservationReleaseFromEffect(tx.Reservation)
	}
	if _, open := book.OpenOrder(cmd.OrderID); !open {
		return reservationReleaseFromEffect(tx.Reservation)
	}
	return reservationRelease{}
}

func (a *unifiedAccountApplier) releaseReservationRef(
	tx command.Transaction,
	trades []engine.TradeEvent,
	commandErr error,
) reservationRelease {
	cmd := tx.Command
	if cmd.Kind == command.KindCancel {
		if commandErr != nil {
			return reservationRelease{}
		}
		return reservationRelease{orderID: cmd.OrderID.Uint64()}
	}
	if tx.Reservation == nil {
		return reservationRelease{}
	}
	if commandErr != nil {
		return reservationReleaseFromEffect(tx.Reservation)
	}
	for _, trade := range trades {
		if trade.BidOrder.ID == cmd.OrderID &&
			trade.BidOrder.Status == engine.OrderStatusFilled {
			return reservationRelease{}
		}
		if trade.AskOrder.ID == cmd.OrderID &&
			trade.AskOrder.Status == engine.OrderStatusFilled {
			return reservationRelease{}
		}
	}
	book := a.books[Market(cmd.Market)]
	if book == nil {
		return reservationReleaseFromEffect(tx.Reservation)
	}
	if _, open := book.OpenOrder(cmd.OrderID); !open {
		return reservationReleaseFromEffect(tx.Reservation)
	}
	return reservationRelease{}
}

func unifiedMutationTime(timestamp int64) int64 {
	if timestamp <= 0 {
		return time.Now().UnixMilli()
	}
	return timestamp / int64(time.Millisecond)
}

var _ sequencer.TransactionApplier = (*unifiedAccountApplier)(nil)
var _ sequencer.StagedTransactionApplier = (*unifiedAccountApplier)(nil)
var _ sequencer.StagedBatchTransactionApplier = (*unifiedAccountApplier)(nil)
