package httpapi

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/command"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/ingest"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/sequencer"
)

type preparedBatchCommand struct {
	command      command.Command
	plan         orderReservationPlan
	hasPlan      bool
	preflightErr error
}

type batchOrderOwner struct {
	market string
	userID int64
}

type batchAccountKey struct {
	userID int64
	base   string
	quote  string
}

type batchIngestState struct {
	prepared               []preparedBatchCommand
	transactions           []command.Transaction
	reservations           []command.ReservationEffect
	submitIndexes          []int
	sequencerResults       []sequencer.BatchResult
	successful             []int
	sequencerResultByIndex map[int]sequencer.Result
	orderOwners            map[engine.OrderID]batchOrderOwner
	accountErrors          map[batchAccountKey]error
	tradesByMarket         map[Market][]engine.TradeEvent
	tradeCommandIndexes    []int
}

func (ex *Exchange) acquireBatchIngestState(size int) *batchIngestState {
	state, _ := ex.batchIngestPool.Get().(*batchIngestState)
	if state == nil {
		state = &batchIngestState{}
	}
	clear(state.prepared)
	if cap(state.prepared) < size {
		state.prepared = make([]preparedBatchCommand, size)
	} else {
		state.prepared = state.prepared[:size]
	}
	clear(state.transactions)
	if cap(state.transactions) < size {
		state.transactions = make([]command.Transaction, 0, size)
	} else {
		state.transactions = state.transactions[:0]
	}
	clear(state.reservations)
	if cap(state.reservations) < size {
		state.reservations = make([]command.ReservationEffect, size)
	} else {
		state.reservations = state.reservations[:size]
	}
	if cap(state.submitIndexes) < size {
		state.submitIndexes = make([]int, 0, size)
	} else {
		state.submitIndexes = state.submitIndexes[:0]
	}
	if cap(state.successful) < size {
		state.successful = make([]int, 0, size)
	} else {
		state.successful = state.successful[:0]
	}
	clear(state.sequencerResults)
	if cap(state.sequencerResults) < size {
		state.sequencerResults = make([]sequencer.BatchResult, size)
	} else {
		state.sequencerResults = state.sequencerResults[:size]
	}
	if state.sequencerResultByIndex == nil {
		state.sequencerResultByIndex = make(map[int]sequencer.Result)
	} else {
		clear(state.sequencerResultByIndex)
	}
	if state.orderOwners == nil {
		state.orderOwners = make(map[engine.OrderID]batchOrderOwner)
	} else {
		clear(state.orderOwners)
	}
	if state.accountErrors == nil {
		state.accountErrors = make(map[batchAccountKey]error)
	} else {
		clear(state.accountErrors)
	}
	if state.tradesByMarket == nil {
		state.tradesByMarket = make(map[Market][]engine.TradeEvent)
	} else {
		clear(state.tradesByMarket)
	}
	if cap(state.tradeCommandIndexes) < size {
		state.tradeCommandIndexes = make([]int, 0, size)
	} else {
		state.tradeCommandIndexes = state.tradeCommandIndexes[:0]
	}
	return state
}

func (ex *Exchange) releaseBatchIngestState(state *batchIngestState) {
	if state == nil {
		return
	}
	clear(state.prepared)
	state.prepared = state.prepared[:0]
	clear(state.transactions)
	state.transactions = state.transactions[:0]
	clear(state.reservations)
	state.reservations = state.reservations[:0]
	state.submitIndexes = state.submitIndexes[:0]
	state.successful = state.successful[:0]
	clear(state.sequencerResults)
	state.sequencerResults = state.sequencerResults[:0]
	clear(state.sequencerResultByIndex)
	clear(state.orderOwners)
	clear(state.accountErrors)
	clear(state.tradesByMarket)
	state.tradeCommandIndexes = state.tradeCommandIndexes[:0]
	ex.batchIngestPool.Put(state)
}

// AppendBatch implements the ordered UDS batch contract. Validation and
// reservation preparation run through the adaptive pool, reservations commit
// in one ordered account transaction, and the sequencer receives the surviving
// commands as one ordered batch.
func (ex *Exchange) AppendBatch(
	ctx context.Context,
	payloads [][]byte,
) ([]ingest.AppendResult, error) {
	return ex.AppendBatchInto(ctx, payloads, nil)
}

func (ex *Exchange) AppendBatchInto(
	ctx context.Context,
	payloads [][]byte,
	resultsBuf []ingest.AppendResult,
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
	state := ex.acquireBatchIngestState(len(payloads))
	defer ex.releaseBatchIngestState(state)
	prepared := state.prepared
	for i := range payloads {
		cmd, decodeErr := command.Decode(payloads[i])
		if decodeErr != nil {
			prepared[i].preflightErr = decodeErr
			continue
		}
		prepared[i].command = cmd
	}
	ex.resolveBatchOrderOwners(prepared, state.orderOwners)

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

	ex.ensureBatchAccounts(ctx, prepared, state.accountErrors)

	results := resultsBuf
	if cap(results) < len(prepared) {
		results = make([]ingest.AppendResult, len(prepared))
	} else {
		results = results[:len(prepared)]
		clear(results)
	}
	transactions := state.transactions
	submitIndexes := state.submitIndexes
	createdAt := time.Now().UnixMilli()
	for i := range prepared {
		entry := &prepared[i]
		if entry.preflightErr != nil {
			results[i].Err = entry.preflightErr
			continue
		}
		transaction := command.Transaction{Command: entry.command}
		if entry.hasPlan && entry.plan.amount > 0 {
			reservation := &state.reservations[i]
			*reservation = command.ReservationEffect{
				OrderID:       entry.plan.orderID,
				ReservationID: entry.plan.reservationID,
				UserID:        entry.plan.userID,
				Currency:      entry.plan.currency,
				Amount:        int64(entry.plan.amount),
				CreatedAt:     createdAt,
			}
			transaction.Reservation = reservation
		}
		transactions = append(transactions, transaction)
		submitIndexes = append(submitIndexes, i)
	}
	if len(transactions) == 0 {
		return results, nil
	}

	batchResults, submitErr := ex.runtime.sequencer.SubmitTransactionsInto(
		ctx,
		transactions,
		state.sequencerResults[:len(transactions)],
	)
	if submitErr != nil {
		for _, index := range submitIndexes {
			results[index].Err = submitErr
		}
		return results, nil
	}
	successful := state.successful
	sequencerResults := state.sequencerResultByIndex
	for i, index := range submitIndexes {
		if i >= len(batchResults) {
			results[index].Err = fmt.Errorf("gateway: missing batch sequencer result")
			continue
		}
		result := batchResults[i]
		results[index].Index = result.Result.Index
		if result.Err != nil {
			results[index].Err = result.Err
			continue
		}
		successful = append(successful, index)
		sequencerResults[index] = result.Result
	}

	tradesByMarket := state.tradesByMarket
	tradeCommandIndexes := state.tradeCommandIndexes
	for _, index := range successful {
		entry := &prepared[index]
		result := sequencerResults[index]
		switch entry.command.Kind {
		case command.KindCancel:
			ex.removeUserOrderReference(entry.command.OrderID, entry.command.UserID)
		case command.KindPlaceMarket:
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

func (ex *Exchange) resolveBatchOrderOwners(
	prepared []preparedBatchCommand,
	created map[engine.OrderID]batchOrderOwner,
) {
	for i := range prepared {
		cmd := prepared[i].command
		if cmd.Kind == command.KindPlaceLimit || cmd.Kind == command.KindPlaceMarket {
			created[cmd.OrderID] = batchOrderOwner{
				market: cmd.Market,
				userID: cmd.UserID,
			}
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
	errs map[batchAccountKey]error,
) {
	for i := range prepared {
		entry := &prepared[i]
		if entry.preflightErr != nil || !entry.hasPlan {
			continue
		}
		key := batchAccountKey{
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
