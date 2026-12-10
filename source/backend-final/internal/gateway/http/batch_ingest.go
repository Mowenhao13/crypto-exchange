package httpapi

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
	accountdurable "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account/durable"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/command"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/ingest"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/sequencer"
	"github.com/sirupsen/logrus"
)

type preparedBatchCommand struct {
	command      command.Command
	plan         orderReservationPlan
	hasPlan      bool
	reserved     bool
	preflightErr error
}

// AppendBatch implements the ordered UDS batch contract. Validation and
// reservation preparation run through the adaptive pool, reservations commit
// in one ordered account transaction, and the sequencer receives the surviving
// commands as one ordered batch.
func (ex *Exchange) AppendBatch(
	ctx context.Context,
	payloads [][]byte,
) ([]ingest.AppendResult, error) {
	if len(payloads) == 0 {
		return []ingest.AppendResult{}, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if ex.runtime == nil || ex.runtime.sequencer == nil {
		return nil, fmt.Errorf("gateway: matching sequencer unavailable")
	}
	executor, err := ex.ensureBatchPool()
	if err != nil {
		return nil, err
	}

	prepared := make([]preparedBatchCommand, len(payloads))
	for i := range payloads {
		cmd, decodeErr := command.Decode(payloads[i])
		if decodeErr != nil {
			prepared[i].preflightErr = decodeErr
			continue
		}
		prepared[i].command = cmd
	}
	ex.resolveBatchOrderOwners(prepared)

	_ = executor.run(ctx, len(prepared), func(i int) error {
		entry := &prepared[i]
		if entry.preflightErr != nil {
			return nil
		}
		if err := ctx.Err(); err != nil {
			entry.preflightErr = err
			return nil
		}
		cmd := entry.command
		switch cmd.Kind {
		case command.KindCancel:
			if strings.TrimSpace(cmd.Market) == "" || cmd.UserID <= 0 {
				entry.preflightErr = fmt.Errorf("gateway: order not found")
			}
			return nil
		case command.KindPlaceLimit, command.KindPlaceMarket:
			book, ok := ex.orderbooks[Market(cmd.Market)]
			if !ok {
				entry.preflightErr = fmt.Errorf("gateway: market not found")
				return nil
			}
			orderType := LimitOrder
			if cmd.Kind == command.KindPlaceMarket {
				orderType = MarketOrder
			}
			plan, err := prepareOrderReservation(
				Market(cmd.Market),
				orderType,
				cmd.Price,
				cmd.OrderSpec(),
				book,
			)
			if err != nil {
				entry.preflightErr = err
				return nil
			}
			entry.plan = plan
			entry.hasPlan = true
			return nil
		case command.KindMove:
			entry.preflightErr = fmt.Errorf("gateway: move ingress requires balance amendment support")
			return nil
		default:
			entry.preflightErr = fmt.Errorf("gateway: unsupported command kind %d", cmd.Kind)
			return nil
		}
	})

	ex.ensureBatchAccounts(ctx, prepared)
	unified := ex.runtime != nil && ex.runtime.unifiedCommandWAL
	if !unified {
		ex.reserveBatchFunds(ctx, prepared)
	}

	results := make([]ingest.AppendResult, len(prepared))
	commands := make([]command.Command, 0, len(prepared))
	transactions := make([]command.Transaction, 0, len(prepared))
	submitIndexes := make([]int, 0, len(prepared))
	createdAt := time.Now().UnixMilli()
	for i := range prepared {
		entry := &prepared[i]
		if entry.preflightErr != nil {
			results[i].Err = entry.preflightErr
			continue
		}
		commands = append(commands, entry.command)
		transaction := command.Transaction{Command: entry.command}
		if unified && entry.hasPlan && entry.plan.amount > 0 {
			transaction.Reservation = &command.ReservationEffect{
				ReservationID: entry.plan.reservationID,
				UserID:        entry.plan.userID,
				Currency:      entry.plan.currency,
				Amount:        int64(entry.plan.amount),
				CreatedAt:     createdAt,
			}
		}
		transactions = append(transactions, transaction)
		submitIndexes = append(submitIndexes, i)
	}
	if len(commands) == 0 {
		return results, nil
	}

	var batchResults []sequencer.BatchResult
	var submitErr error
	if unified {
		batchResults, submitErr = ex.runtime.sequencer.SubmitTransactions(ctx, transactions)
	} else {
		batchResults, submitErr = ex.runtime.sequencer.SubmitBatch(ctx, commands)
	}
	if submitErr != nil {
		for _, index := range submitIndexes {
			results[index].Err = submitErr
			ex.releasePreparedReservation(context.Background(), &prepared[index])
		}
		return results, nil
	}
	successful := make([]int, 0, len(submitIndexes))
	sequencerResults := make(map[int]sequencer.Result, len(submitIndexes))
	releaseIndexes := make([]int, 0, len(submitIndexes))
	releaseIDs := make([]string, 0, len(submitIndexes))
	for i, index := range submitIndexes {
		if i >= len(batchResults) {
			results[index].Err = fmt.Errorf("gateway: missing batch sequencer result")
			ex.releasePreparedReservation(context.Background(), &prepared[index])
			continue
		}
		result := batchResults[i]
		results[index].Index = result.Result.Index
		if result.Err != nil {
			results[index].Err = result.Err
			ex.releasePreparedReservation(context.Background(), &prepared[index])
			continue
		}
		successful = append(successful, index)
		sequencerResults[index] = result.Result
		if ex.runtime != nil && (ex.runtime.asyncClearing || ex.runtime.unifiedCommandWAL) {
			continue
		}
		switch prepared[index].command.Kind {
		case command.KindCancel:
			releaseIndexes = append(releaseIndexes, index)
			releaseIDs = append(
				releaseIDs,
				orderReservationID(prepared[index].command.OrderID),
			)
		case command.KindPlaceMarket:
			releaseIndexes = append(releaseIndexes, index)
			releaseIDs = append(releaseIDs, prepared[index].plan.reservationID)
		}
	}

	releaseErrors := make(map[int]error, len(releaseIndexes))
	if len(releaseIDs) > 0 {
		_, errs := ex.accounts.ReleaseReservations(ctx, releaseIDs)
		for i, index := range releaseIndexes {
			if i < len(errs) {
				releaseErrors[index] = errs[i]
			} else {
				releaseErrors[index] = fmt.Errorf("gateway: missing batch release result")
			}
		}
	}

	tradesByMarket := make(map[Market][]engine.TradeEvent)
	tradeCommandIndexes := make([]int, 0)
	for _, index := range successful {
		entry := &prepared[index]
		result := sequencerResults[index]
		releaseErr := releaseErrors[index]
		if isBenignReservationReleaseError(releaseErr) {
			releaseErr = nil
		}
		switch entry.command.Kind {
		case command.KindCancel:
			ex.removeUserOrderReference(entry.command.OrderID, entry.command.UserID)
			results[index].Err = releaseErr
		case command.KindPlaceMarket:
			if releaseErr == nil {
				entry.reserved = false
			}
			if releaseErr != nil {
				results[index].Err = releaseErr
				continue
			}
			if len(result.Trades) > 0 {
				market := Market(entry.command.Market)
				tradesByMarket[market] = append(tradesByMarket[market], result.Trades...)
				tradeCommandIndexes = append(tradeCommandIndexes, index)
			}
		case command.KindPlaceLimit:
			if err := ex.finalizeBatchPlaceLimit(ctx, entry, result); err != nil {
				results[index].Err = err
				continue
			}
			if len(result.Trades) > 0 {
				market := Market(entry.command.Market)
				tradesByMarket[market] = append(tradesByMarket[market], result.Trades...)
				tradeCommandIndexes = append(tradeCommandIndexes, index)
			}
		default:
			results[index].Err = fmt.Errorf(
				"gateway: unsupported batch command kind %d",
				entry.command.Kind,
			)
		}
	}
	if err := ex.handleMatchBatch(ctx, tradesByMarket); err != nil {
		for _, index := range tradeCommandIndexes {
			results[index].Err = err
		}
	}
	return results, nil
}

func isBenignReservationReleaseError(err error) bool {
	return errors.Is(err, account.ErrReservationNotFound) ||
		errors.Is(err, account.ErrOperationNotFound)
}

func (ex *Exchange) resolveBatchOrderOwners(prepared []preparedBatchCommand) {
	created := make(map[engine.OrderID]struct {
		market string
		userID int64
	})
	for i := range prepared {
		cmd := prepared[i].command
		if cmd.Kind == command.KindPlaceLimit || cmd.Kind == command.KindPlaceMarket {
			created[cmd.OrderID] = struct {
				market string
				userID int64
			}{market: cmd.Market, userID: cmd.UserID}
		}
	}

	for i := range prepared {
		entry := &prepared[i]
		if entry.preflightErr != nil || entry.command.Kind != command.KindCancel {
			continue
		}
		orderID := entry.command.OrderID
		if market, ownerID, ok := ex.orderIndex.Lookup(orderID); ok {
			entry.command.Market = string(market)
			entry.command.UserID = ownerID
			continue
		}
		if order, ok := created[orderID]; ok {
			entry.command.Market = order.market
			entry.command.UserID = order.userID
			continue
		}
		entry.preflightErr = fmt.Errorf("gateway: order not found")
	}
}

func (ex *Exchange) ensureBatchAccounts(
	ctx context.Context,
	prepared []preparedBatchCommand,
) {
	type accountKey struct {
		userID int64
		base   string
		quote  string
	}
	errs := make(map[accountKey]error)
	for i := range prepared {
		entry := &prepared[i]
		if entry.preflightErr != nil || !entry.hasPlan {
			continue
		}
		key := accountKey{
			userID: entry.plan.userID,
			base:   entry.plan.baseCurrency,
			quote:  entry.plan.quoteCurrency,
		}
		err, checked := errs[key]
		if !checked {
			err = ex.ensureAssetsCached(ctx, key.userID, key.base, key.quote)
			errs[key] = err
		}
		if err != nil {
			entry.preflightErr = err
		}
	}
}

func (ex *Exchange) ensureAssetsCached(
	ctx context.Context,
	userID int64,
	currencies ...string,
) error {
	ex.accountCacheMu.Lock()
	defer ex.accountCacheMu.Unlock()

	if ex.ensuredAssets == nil {
		ex.ensuredAssets = make(map[int64]map[string]struct{})
	}
	ensured := ex.ensuredAssets[userID]
	missing := make([]string, 0, len(currencies))
	seen := make(map[string]struct{}, len(currencies))
	for _, currency := range currencies {
		if _, ok := ensured[currency]; ok {
			continue
		}
		if _, ok := seen[currency]; ok {
			continue
		}
		seen[currency] = struct{}{}
		missing = append(missing, currency)
	}
	if len(missing) == 0 {
		return nil
	}
	if _, err := ex.accounts.EnsureAccounts(ctx, userID, missing...); err != nil {
		return err
	}
	ex.rememberEnsuredAssetsLocked(userID, missing)
	return nil
}

func (ex *Exchange) rememberEnsuredAssets(userID int64, currencies []string) {
	ex.accountCacheMu.Lock()
	defer ex.accountCacheMu.Unlock()
	if ex.ensuredAssets == nil {
		ex.ensuredAssets = make(map[int64]map[string]struct{})
	}
	ex.rememberEnsuredAssetsLocked(userID, currencies)
}

func (ex *Exchange) rememberEnsuredAssetsLocked(userID int64, currencies []string) {
	ensured := ex.ensuredAssets[userID]
	if ensured == nil {
		ensured = make(map[string]struct{}, len(currencies))
		ex.ensuredAssets[userID] = ensured
	}
	for _, currency := range currencies {
		ensured[currency] = struct{}{}
	}
}

func (ex *Exchange) reserveBatchFunds(
	ctx context.Context,
	prepared []preparedBatchCommand,
) {
	reservations := make([]account.ReservationRequest, 0, len(prepared))
	indexes := make([]int, 0, len(prepared))
	for i := range prepared {
		entry := &prepared[i]
		if entry.preflightErr != nil || !entry.hasPlan || entry.plan.amount == 0 {
			continue
		}
		reservations = append(reservations, account.ReservationRequest{
			ReservationID: entry.plan.reservationID,
			UserID:        entry.plan.userID,
			Currency:      entry.plan.currency,
			Amount:        entry.plan.amount,
		})
		indexes = append(indexes, i)
	}
	if len(reservations) == 0 {
		return
	}
	reservationResults := ex.accounts.ReserveBatch(ctx, reservations)
	var overloadErr error
	for i, index := range indexes {
		if i < len(reservationResults) && reservationResults[i] != nil {
			prepared[index].preflightErr = reservationResults[i]
			if errors.Is(reservationResults[i], accountdurable.ErrProjectionOverloaded) {
				overloadErr = accountdurable.ErrProjectionOverloaded
			}
			continue
		}
		prepared[index].reserved = true
	}
	if overloadErr == nil {
		return
	}
	releaseIDs := make([]string, 0, len(prepared))
	for i := range prepared {
		if prepared[i].reserved {
			releaseIDs = append(releaseIDs, prepared[i].plan.reservationID)
		}
	}
	if len(releaseIDs) > 0 {
		_, _ = ex.accounts.ReleaseReservations(context.Background(), releaseIDs)
	}
	for i := range prepared {
		prepared[i].reserved = false
		prepared[i].preflightErr = overloadErr
	}
}

func (ex *Exchange) releasePreparedReservation(
	ctx context.Context,
	prepared *preparedBatchCommand,
) {
	if prepared == nil || !prepared.reserved {
		return
	}
	prepared.reserved = false
	_, err := ex.accounts.ReleaseReservation(ctx, prepared.plan.reservationID)
	if err != nil && !isBenignReservationReleaseError(err) {
		logrus.WithError(err).
			WithField("reservationID", prepared.plan.reservationID).
			Error("failed to release rejected batch reservation")
	}
}

func (ex *Exchange) finalizeBatchPlaceLimit(
	_ context.Context,
	prepared *preparedBatchCommand,
	_ sequencer.Result,
) error {
	cmd := prepared.command
	book := ex.orderbooks[Market(cmd.Market)]
	if _, open := book.OpenOrder(cmd.OrderID); open {
		ex.orderIndex.Add(cmd.OrderID, cmd.UserID, Market(cmd.Market))
	}
	return nil
}
