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
		Kind:          account.MutationReserve,
		UserID:        tx.Reservation.UserID,
		Currency:      tx.Reservation.Currency,
		ReservationID: tx.Reservation.ReservationID,
		Amount:        account.Amount(tx.Reservation.Amount),
		CreatedAt:     tx.Reservation.CreatedAt,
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
	errs := make([]error, len(txs))
	manager := a.pipeline
	if manager == nil {
		for i := range errs {
			errs[i] = errors.New("gateway: pipelined unified account transactions are unavailable")
		}
		return errs
	}
	type batchedMutation struct {
		position int
		mutation account.Mutation
	}
	batch := make([]batchedMutation, 0, len(txs))
	for i, tx := range txs {
		var accountMutations []account.Mutation
		if command.IsAccountOnlyTransaction(tx) {
			var err error
			accountMutations, err = decodeUnifiedAccountEffects(tx.AccountEffects)
			if err != nil {
				errs[i] = err
				break
			}
		}
		if err := manager.BeginPipelinedTransaction(indexes[i]); err != nil {
			errs[i] = err
			break
		}
		if len(accountMutations) > 0 {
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
		batch = append(batch, batchedMutation{
			position: i,
			mutation: account.Mutation{
				Kind:          account.MutationReserve,
				UserID:        tx.Reservation.UserID,
				Currency:      tx.Reservation.Currency,
				ReservationID: tx.Reservation.ReservationID,
				Amount:        account.Amount(tx.Reservation.Amount),
				CreatedAt:     tx.Reservation.CreatedAt,
			},
		})
	}
	if len(batch) > 0 {
		mutations := make([]account.Mutation, len(batch))
		for i := range batch {
			mutations[i] = batch[i].mutation
		}
		batchErrors := manager.ApplyPipelinedMutations(ctx, mutations)
		for i, err := range batchErrors {
			if err == nil {
				continue
			}
			position := batch[i].position
			if account.IsDomainError(err) {
				errs[position] = sequencer.MarkTransactionDomainError(err)
			} else {
				errs[position] = fmt.Errorf("gateway: pipelined account prepare: %w", err)
			}
			break
		}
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
	errs := make([]error, len(txs))
	manager := a.pipeline
	if manager == nil {
		for i := range errs {
			errs[i] = errors.New("gateway: pipelined unified account transactions are unavailable")
		}
		return errs
	}
	settlementsBy := make([][]account.TradeSettlement, len(txs))
	mutationsBy := make([][]account.Mutation, len(txs))
	batch := make([]account.Mutation, 0, len(txs)*2)
	batchPositions := make([]int, 0, len(txs)*2)
	for i, tx := range txs {
		if command.IsAccountOnlyTransaction(tx) {
			continue
		}
		var settlements []account.TradeSettlement
		if len(results[i].Trades) > 0 {
			var err error
			settlements, err = clearing.BuildTradeSettlements(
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
			settlementMutation := account.Mutation{
				Kind:        account.MutationSettleTrades,
				Settlements: settlements,
				CreatedAt:   unifiedMutationTime(tx.Command.Timestamp),
			}
			mutationsBy[i] = append(mutationsBy[i], settlementMutation)
			batch = append(batch, settlementMutation)
			batchPositions = append(batchPositions, i)
		}
		if reservationID := a.releaseReservationIDObserved(
			tx,
			results[i].Trades,
			results[i].Err,
			results[i].OrderOpen,
			results[i].OrderStateKnown,
		); reservationID != "" {
			releaseMutation := account.Mutation{
				Kind:          account.MutationReleaseReservation,
				ReservationID: reservationID,
				CreatedAt:     unifiedMutationTime(tx.Command.Timestamp),
			}
			mutationsBy[i] = append(mutationsBy[i], releaseMutation)
			batch = append(batch, releaseMutation)
			batchPositions = append(batchPositions, i)
		}
	}
	if len(batch) > 0 {
		batchErrors := manager.ApplyPipelinedMutations(ctx, batch)
		for i, err := range batchErrors {
			if err == nil ||
				errors.Is(err, account.ErrReservationNotFound) ||
				errors.Is(err, account.ErrOperationNotFound) {
				continue
			}
			position := batchPositions[i]
			errs[position] = fmt.Errorf("gateway: pipelined account finalize: %w", err)
			break
		}
	}
	for i := range errs {
		if errs[i] != nil {
			for j := i; j < len(txs); j++ {
				manager.AbortPipelinedTransaction(indexes[j])
			}
			return errs
		}
	}
	for i, tx := range txs {
		if err := manager.FinishPipelinedTransaction(indexes[i]); err != nil {
			errs[i] = fmt.Errorf("gateway: finish pipelined account transaction: %w", err)
			for j := i + 1; j < len(txs); j++ {
				manager.AbortPipelinedTransaction(indexes[j])
			}
			return errs
		}
		var mutations []account.Mutation
		if command.IsAccountOnlyTransaction(tx) {
			mutations, _ = decodeUnifiedAccountEffects(tx.AccountEffects)
		} else {
			mutations = mutationsBy[i]
		}
		a.publishBalances(ctx, tx, mutations, settlementsBy[i], results[i].Trades)
	}
	return errs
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
		Kind:          account.MutationReserve,
		UserID:        tx.Reservation.UserID,
		Currency:      tx.Reservation.Currency,
		ReservationID: tx.Reservation.ReservationID,
		Amount:        account.Amount(tx.Reservation.Amount),
		CreatedAt:     tx.Reservation.CreatedAt,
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
	if reservationID := a.releaseReservationIDObserved(
		tx,
		trades,
		commandErr,
		orderOpen,
		orderStateKnown,
	); reservationID != "" {
		mutations = append(mutations, account.Mutation{
			Kind:          account.MutationReleaseReservation,
			ReservationID: reservationID,
			CreatedAt:     unifiedMutationTime(cmd.Timestamp),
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
	if reservationID := a.releaseReservationID(tx, trades, commandErr); reservationID != "" {
		mutations = append(mutations, account.Mutation{
			Kind:          account.MutationReleaseReservation,
			ReservationID: reservationID,
			CreatedAt:     unifiedMutationTime(cmd.Timestamp),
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

func (a *unifiedAccountApplier) releaseReservationIDObserved(
	tx command.Transaction,
	trades []engine.TradeEvent,
	commandErr error,
	orderOpen bool,
	orderStateKnown bool,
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
	if orderStateKnown {
		if !orderOpen {
			return tx.Reservation.ReservationID
		}
		return ""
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
var _ sequencer.StagedTransactionApplier = (*unifiedAccountApplier)(nil)
var _ sequencer.StagedBatchTransactionApplier = (*unifiedAccountApplier)(nil)
