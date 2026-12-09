package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/command"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/ingest"
	itchreplay "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/replay/itch"
)

var errReplayOverload = errors.New("replay: upstream overloaded")

type batchActionKind uint8

const (
	batchActionEvict batchActionKind = iota + 1
	batchActionAdd
	batchActionExecute
	batchActionCancel
	batchActionDelete
	batchActionReplace
)

type batchAction struct {
	kind           batchActionKind
	ref            uint64
	newRef         uint64
	order          liveOrder
	commandIndex   int
	replacementIdx int
	remaining      uint32
}

type pendingOrder struct {
	order  liveOrder
	exists bool
}

type batchPlanner struct {
	worker        *replayWorker
	overlay       map[uint64]pendingOrder
	liveRefs      []uint64
	evictAt       int
	live          int
	marketLive    map[string]int
	marketEvictAt map[string]int

	commands []command.Command
	actions  []batchAction
}

func newBatchPlanner(worker *replayWorker) *batchPlanner {
	planner := &batchPlanner{
		worker:        worker,
		overlay:       make(map[uint64]pendingOrder),
		live:          len(worker.orders),
		marketLive:    make(map[string]int, len(worker.marketCounts)),
		marketEvictAt: make(map[string]int),
	}
	for market, count := range worker.marketCounts {
		planner.marketLive[market] = count
	}
	for _, ref := range worker.liveRefs {
		if _, ok := worker.orders[ref]; ok {
			planner.liveRefs = append(planner.liveRefs, ref)
		}
	}
	return planner
}

func (p *batchPlanner) lookup(ref uint64) (liveOrder, bool) {
	if pending, ok := p.overlay[ref]; ok {
		return pending.order, pending.exists
	}
	order, ok := p.worker.orders[ref]
	return order, ok
}

func (p *batchPlanner) set(ref uint64, order liveOrder) {
	existing, ok := p.lookup(ref)
	if !ok {
		p.live++
		p.marketLive[order.market]++
	} else if existing.market != order.market {
		p.marketLive[existing.market]--
		p.marketLive[order.market]++
	}
	p.overlay[ref] = pendingOrder{order: order, exists: true}
	p.liveRefs = append(p.liveRefs, ref)
}

func (p *batchPlanner) remove(ref uint64) bool {
	order, ok := p.lookup(ref)
	if !ok {
		return false
	}
	p.marketLive[order.market]--
	p.overlay[ref] = pendingOrder{order: order, exists: false}
	p.live--
	return true
}

func (p *batchPlanner) appendCommand(cmd command.Command) int {
	index := len(p.commands)
	p.commands = append(p.commands, cmd)
	return index
}

func (p *batchPlanner) planEviction(market string) bool {
	cursor := &p.evictAt
	if market != "" {
		value := p.marketEvictAt[market]
		cursor = &value
		defer func() { p.marketEvictAt[market] = value }()
	}
	for attempts := 0; attempts < len(p.liveRefs); attempts++ {
		if *cursor >= len(p.liveRefs) {
			*cursor = 0
		}
		ref := p.liveRefs[*cursor]
		(*cursor)++
		order, ok := p.lookup(ref)
		if !ok {
			continue
		}
		if market != "" && order.market != market {
			continue
		}
		p.remove(ref)
		index := p.appendCommand(command.Command{
			Kind:    command.KindCancel,
			Market:  order.market,
			OrderID: order.exchangeID,
			UserID:  order.userID,
		})
		p.actions = append(p.actions, batchAction{
			kind:         batchActionEvict,
			ref:          ref,
			order:        order,
			commandIndex: index,
		})
		return true
	}
	return false
}

func (p *batchPlanner) planAdd(message itchreplay.Message) {
	if message.Shares == 0 || message.Price == 0 {
		p.worker.state.skipped.Add(1)
		return
	}
	if _, exists := p.lookup(message.OrderRef); exists {
		p.worker.state.skipped.Add(1)
		return
	}
	market := p.worker.marketFor(message.Stock, message.StockLocate)
	marketLimit := p.worker.cfg.maxOutstandingForMarket(message.StockLocate)
	for p.marketLive[market] >= marketLimit {
		if !p.planEviction(market) {
			p.worker.state.skipped.Add(1)
			return
		}
	}
	for p.projectedGlobalLive() >= p.worker.cfg.maxOutstanding {
		if len(p.commands) >= p.worker.cfg.maxBatchCommands-2 {
			p.worker.state.skipped.Add(1)
			return
		}
		if !p.planEviction("") {
			p.worker.state.skipped.Add(1)
			return
		}
	}
	for p.live >= p.worker.cfg.maxOutstandingPerWorker {
		if !p.planEviction("") {
			p.worker.state.skipped.Add(1)
			return
		}
	}
	cmd, order, err := p.worker.makePlaceCommand(
		p.worker.userFor(message.OrderRef, 0),
		message.Side == 'B',
		message.Shares,
		priceTicks(message.Price),
		market,
		engine.TimeInForceGTC,
	)
	if err != nil {
		return
	}
	order.stock = message.Stock
	index := p.appendCommand(cmd)
	p.set(message.OrderRef, order)
	p.actions = append(p.actions, batchAction{
		kind:           batchActionAdd,
		ref:            message.OrderRef,
		order:          order,
		commandIndex:   index,
		replacementIdx: -1,
	})
}

func (p *batchPlanner) projectedGlobalLive() int {
	delta := p.live - len(p.worker.orders)
	return int(p.worker.state.liveOrders.Load()) + delta
}

func (p *batchPlanner) planExecute(message itchreplay.Message) {
	order, ok := p.lookup(message.OrderRef)
	if !ok {
		p.worker.state.skipped.Add(1)
		return
	}
	shares := message.Shares
	if shares > order.remaining {
		shares = order.remaining
	}
	if shares == 0 {
		return
	}
	price := order.price
	if message.Price > 0 {
		price = priceTicks(message.Price)
	}
	cmd, _, err := p.worker.makePlaceCommand(
		p.worker.takerUser(order.userID),
		!order.bid,
		shares,
		price,
		order.market,
		engine.TimeInForceIOC,
	)
	if err != nil {
		return
	}
	index := p.appendCommand(cmd)
	remaining := order.remaining - shares
	order.remaining = remaining
	if remaining == 0 {
		p.remove(message.OrderRef)
	} else {
		p.set(message.OrderRef, order)
	}
	p.actions = append(p.actions, batchAction{
		kind:           batchActionExecute,
		ref:            message.OrderRef,
		order:          order,
		commandIndex:   index,
		replacementIdx: -1,
		remaining:      remaining,
	})
}

func (p *batchPlanner) planCancel(message itchreplay.Message) {
	order, ok := p.lookup(message.OrderRef)
	if !ok {
		p.worker.state.skipped.Add(1)
		return
	}
	remaining := order.remaining
	if message.Shares > 0 {
		if message.Shares >= remaining {
			remaining = 0
		} else {
			remaining -= message.Shares
		}
	}
	p.remove(message.OrderRef)
	index := p.appendCommand(command.Command{
		Kind:    command.KindCancel,
		Market:  order.market,
		OrderID: order.exchangeID,
		UserID:  order.userID,
	})
	action := batchAction{
		kind:           batchActionCancel,
		ref:            message.OrderRef,
		order:          order,
		commandIndex:   index,
		replacementIdx: -1,
	}
	if remaining > 0 && message.Type == itchreplay.MessageCancel {
		cmd, replacement, err := p.worker.makePlaceCommand(
			order.userID,
			order.bid,
			remaining,
			order.price,
			order.market,
			engine.TimeInForceGTC,
		)
		if err == nil {
			action.replacementIdx = p.appendCommand(cmd)
			replacement.stock = order.stock
			action.order = replacement
			p.set(message.OrderRef, replacement)
		}
	}
	p.actions = append(p.actions, action)
}

func (p *batchPlanner) planDelete(message itchreplay.Message) {
	order, ok := p.lookup(message.OrderRef)
	if !ok {
		p.worker.state.skipped.Add(1)
		return
	}
	p.remove(message.OrderRef)
	index := p.appendCommand(command.Command{
		Kind:    command.KindCancel,
		Market:  order.market,
		OrderID: order.exchangeID,
		UserID:  order.userID,
	})
	p.actions = append(p.actions, batchAction{
		kind:           batchActionDelete,
		ref:            message.OrderRef,
		order:          order,
		commandIndex:   index,
		replacementIdx: -1,
	})
}

func (p *batchPlanner) planReplace(message itchreplay.Message) {
	old, ok := p.lookup(message.OrderRef)
	if !ok {
		p.worker.state.skipped.Add(1)
		return
	}
	p.remove(message.OrderRef)
	cancelIndex := p.appendCommand(command.Command{
		Kind:    command.KindCancel,
		Market:  old.market,
		OrderID: old.exchangeID,
		UserID:  old.userID,
	})
	price := old.price
	if message.Price > 0 {
		price = priceTicks(message.Price)
	}
	cmd, order, err := p.worker.makePlaceCommand(
		old.userID,
		old.bid,
		message.Shares,
		price,
		old.market,
		engine.TimeInForceGTC,
	)
	if err != nil {
		p.actions = append(p.actions, batchAction{
			kind:           batchActionDelete,
			ref:            message.OrderRef,
			order:          old,
			commandIndex:   cancelIndex,
			replacementIdx: -1,
		})
		return
	}
	order.stock = old.stock
	placeIndex := p.appendCommand(cmd)
	p.set(message.NewOrderRef, order)
	p.actions = append(p.actions, batchAction{
		kind:           batchActionReplace,
		ref:            message.OrderRef,
		newRef:         message.NewOrderRef,
		order:          order,
		commandIndex:   cancelIndex,
		replacementIdx: placeIndex,
	})
}

func (w *replayWorker) handleBatch(
	ctx context.Context,
	messages []itchreplay.Message,
) error {
	if len(messages) == 0 {
		return nil
	}
	planner := newBatchPlanner(w)
	for i := range messages {
		if len(planner.commands) >= w.cfg.maxBatchCommands-2 {
			if err := w.flushPlanner(ctx, planner); err != nil {
				return err
			}
			planner = newBatchPlanner(w)
		}
		message := messages[i]
		switch message.Type {
		case itchreplay.MessageAddNoMPID, itchreplay.MessageAddMPID:
			planner.planAdd(message)
		case itchreplay.MessageExecute, itchreplay.MessageExecuteAt:
			planner.planExecute(message)
		case itchreplay.MessageCancel:
			planner.planCancel(message)
		case itchreplay.MessageDelete:
			planner.planDelete(message)
		case itchreplay.MessageReplace:
			planner.planReplace(message)
		}
	}
	return w.flushPlanner(ctx, planner)
}

func (w *replayWorker) flushPlanner(ctx context.Context, planner *batchPlanner) error {
	if len(planner.commands) == 0 {
		return nil
	}
	retryDelay := 50 * time.Millisecond
	var results []ingest.AppendResult
	for {
		var err error
		results, err = w.submitBatch(ctx, planner.commands)
		if err == nil {
			break
		}
		if !isRetryableOverload(err) {
			return err
		}
		timer := time.NewTimer(retryDelay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		if retryDelay < time.Second {
			retryDelay *= 2
			if retryDelay > time.Second {
				retryDelay = time.Second
			}
		}
	}
	w.applyBatchActions(planner.actions, results)
	return nil
}

func (w *replayWorker) submitBatch(
	ctx context.Context,
	commands []command.Command,
) ([]ingest.AppendResult, error) {
	if w.limiter != nil {
		weight := int64(len(commands))
		if weight > w.cfg.maxInflightCommands {
			return nil, fmt.Errorf(
				"ordered batch size %d exceeds max in-flight commands %d",
				weight,
				w.cfg.maxInflightCommands,
			)
		}
		if err := w.limiter.Acquire(ctx, weight); err != nil {
			return nil, err
		}
		defer w.limiter.Release(weight)
	}
	payloads := make([][]byte, len(commands))
	for i := range commands {
		if commands[i].Timestamp == 0 {
			commands[i].Timestamp = time.Now().UnixNano()
		}
		payload, err := command.Encode(commands[i])
		if err != nil {
			w.state.skipped.Add(1)
			return nil, err
		}
		payloads[i] = payload
	}
	started := time.Now()
	requestCtx, cancel := context.WithTimeout(ctx, w.cfg.requestTimeout)
	defer cancel()
	results, err := w.client.AppendBatch(requestCtx, payloads)
	elapsed := time.Since(started)
	w.state.recordLatency(elapsed)
	w.state.commands.Add(uint64(len(commands)))
	w.state.batches.Add(1)
	if w.metrics != nil {
		w.metrics.recordBatch(ctx, len(commands), elapsed)
	}
	if err != nil {
		if isRetryableOverload(err) {
			return nil, errReplayOverload
		}
		w.state.errors.Add(uint64(len(commands)))
		if w.metrics != nil {
			for range commands {
				w.metrics.recordError(ctx)
			}
		}
		return nil, err
	}
	if resultsOverloaded(results) {
		return nil, errReplayOverload
	}
	for i := range results {
		if results[i].Err == nil {
			continue
		}
		if isExpectedLifecycleDrift(results[i].Err) {
			w.state.skipped.Add(1)
			results[i].Err = nil
			continue
		}
		w.state.errors.Add(1)
		if w.metrics != nil {
			w.metrics.recordError(ctx)
		}
		w.recordError(results[i].Err, itchreplay.Message{})
	}
	return results, nil
}

func resultsOverloaded(results []ingest.AppendResult) bool {
	if len(results) == 0 {
		return false
	}
	for _, result := range results {
		if result.Err == nil || !isRetryableOverload(result.Err) {
			return false
		}
	}
	return true
}

func isRetryableOverload(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, errReplayOverload) {
		return true
	}
	message := strings.ToLower(err.Error())
	return strings.Contains(message, "projection overloaded") ||
		strings.Contains(message, "sequencer: overloaded") ||
		strings.Contains(message, "in-flight limit reached") ||
		strings.Contains(message, "ingress queue full")
}

func isExpectedLifecycleDrift(err error) bool {
	if isOrderNotFound(err) {
		return true
	}
	message := strings.ToLower(err.Error())
	return strings.Contains(message, "reservation not found") ||
		strings.Contains(message, "operation not found")
}

func (w *replayWorker) applyBatchActions(
	actions []batchAction,
	results []ingest.AppendResult,
) {
	success := func(index int) bool {
		return index >= 0 && index < len(results) && results[index].Err == nil
	}
	for _, action := range actions {
		ok := success(action.commandIndex)
		switch action.kind {
		case batchActionEvict:
			w.removeOrder(action.ref)
			if ok {
				w.state.cancels.Add(1)
			}
		case batchActionAdd:
			if !ok {
				continue
			}
			w.addOrder(action.ref, action.order)
			w.state.placements.Add(1)
		case batchActionExecute:
			if !ok {
				continue
			}
			w.state.executions.Add(1)
			if action.remaining == 0 {
				w.removeOrder(action.ref)
			} else {
				w.orders[action.ref] = action.order
			}
		case batchActionCancel:
			if !ok {
				continue
			}
			w.removeOrder(action.ref)
			w.state.cancels.Add(1)
			if success(action.replacementIdx) {
				w.addOrder(action.ref, action.order)
				w.state.placements.Add(1)
			}
		case batchActionDelete:
			if !ok {
				continue
			}
			w.removeOrder(action.ref)
			w.state.cancels.Add(1)
		case batchActionReplace:
			w.removeOrder(action.ref)
			if ok {
				w.state.cancels.Add(1)
			}
			if success(action.replacementIdx) {
				w.addOrder(action.newRef, action.order)
				w.state.placements.Add(1)
				w.state.replaces.Add(1)
			}
		}
	}
	w.compactLiveRefs()
}

func (p *batchPlanner) String() string {
	return fmt.Sprintf(
		"commands=%d actions=%d live=%d",
		len(p.commands),
		len(p.actions),
		p.live,
	)
}
