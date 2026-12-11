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
	pendingRefs   []uint64
	pendingRefSet map[uint64]struct{}
	evictAt       int
	live          int
	marketDelta   map[string]int
	marketEvictAt map[string]int

	commands []command.Command
	actions  []batchAction
}

func newBatchPlanner(worker *replayWorker) *batchPlanner {
	commandCapacity := min(worker.cfg.maxBatchCommands, 1_024)
	if commandCapacity < 1 {
		commandCapacity = 1
	}
	planner := &batchPlanner{
		worker:        worker,
		overlay:       make(map[uint64]pendingOrder, commandCapacity),
		pendingRefSet: make(map[uint64]struct{}),
		live:          len(worker.orders),
		marketDelta:   make(map[string]int, min(len(worker.marketCounts), 32)),
		marketEvictAt: make(map[string]int),
		commands:      make([]command.Command, 0, commandCapacity),
		actions:       make([]batchAction, 0, commandCapacity),
	}
	return planner
}

func (p *batchPlanner) reset() {
	clear(p.overlay)
	p.pendingRefs = p.pendingRefs[:0]
	clear(p.pendingRefSet)
	p.live = len(p.worker.orders)
	clear(p.marketDelta)
	p.commands = p.commands[:0]
	p.actions = p.actions[:0]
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
		p.marketDelta[order.market]++
		if _, base := p.worker.orders[ref]; !base {
			if _, pending := p.pendingRefSet[ref]; !pending {
				p.pendingRefSet[ref] = struct{}{}
				p.pendingRefs = append(p.pendingRefs, ref)
			}
		}
	} else if existing.market != order.market {
		p.marketDelta[existing.market]--
		p.marketDelta[order.market]++
	}
	p.overlay[ref] = pendingOrder{order: order, exists: true}
}

func (p *batchPlanner) remove(ref uint64) bool {
	order, ok := p.lookup(ref)
	if !ok {
		return false
	}
	p.marketDelta[order.market]--
	p.overlay[ref] = pendingOrder{order: order, exists: false}
	p.live--
	return true
}

func (p *batchPlanner) liveRefCount() int {
	return len(p.worker.liveRefs) + len(p.pendingRefs)
}

func (p *batchPlanner) liveRefAt(index int) uint64 {
	if index < len(p.worker.liveRefs) {
		return p.worker.liveRefs[index]
	}
	return p.pendingRefs[index-len(p.worker.liveRefs)]
}

func (p *batchPlanner) marketLive(market string) int {
	return p.worker.marketCounts[market] + p.marketDelta[market]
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
	totalRefs := p.liveRefCount()
	for attempts := 0; attempts < totalRefs; attempts++ {
		if *cursor >= totalRefs {
			*cursor = 0
		}
		ref := p.liveRefAt(*cursor)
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
	for p.marketLive(market) >= marketLimit {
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
	planner := w.planner
	if planner == nil {
		planner = newBatchPlanner(w)
		w.planner = planner
	} else {
		planner.reset()
	}
	for i := range messages {
		if len(planner.commands) >= w.cfg.maxBatchCommands-2 {
			if err := w.flushPlanner(ctx, planner); err != nil {
				return err
			}
			planner.reset()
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
	results, err := w.submitBatch(ctx, planner.commands)
	if err != nil {
		return err
	}
	w.applyBatchActions(planner.actions, results)
	return nil
}

type batchSubmitOptions struct {
	throttle bool
	record   bool
}

func (w *replayWorker) submitBatch(
	ctx context.Context,
	commands []command.Command,
) ([]ingest.AppendResult, error) {
	return w.submitBatchWithOptions(ctx, commands, batchSubmitOptions{
		throttle: true,
		record:   true,
	})
}

func (w *replayWorker) submitBatchForCleanup(
	ctx context.Context,
	commands []command.Command,
) ([]ingest.AppendResult, error) {
	return w.submitBatchWithOptions(ctx, commands, batchSubmitOptions{})
}

func (w *replayWorker) submitBatchWithOptions(
	ctx context.Context,
	commands []command.Command,
	options batchSubmitOptions,
) ([]ingest.AppendResult, error) {
	if len(commands) == 0 {
		return []ingest.AppendResult{}, nil
	}
	w.payloads = w.payloads[:0]
	w.payloadCuts = w.payloadCuts[:0]
	w.encodeBuf = w.encodeBuf[:0]
	for i := range commands {
		if commands[i].Timestamp == 0 {
			commands[i].Timestamp = time.Now().UnixNano()
		}
		start := len(w.encodeBuf)
		var err error
		w.encodeBuf, err = command.AppendEncode(w.encodeBuf, commands[i])
		if err != nil {
			w.state.skipped.Add(1)
			return nil, err
		}
		w.payloadCuts = append(w.payloadCuts, start)
	}
	w.payloadCuts = append(w.payloadCuts, len(w.encodeBuf))
	for i := 0; i < len(commands); i++ {
		w.payloads = append(
			w.payloads,
			w.encodeBuf[w.payloadCuts[i]:w.payloadCuts[i+1]],
		)
	}
	payloads := w.payloads
	started := time.Now()
	retry := 0
	for {
		results, err := w.submitBatchAttempt(
			ctx,
			payloads,
			len(commands),
			options.throttle,
		)
		if err == nil {
			if options.record {
				w.state.commands.Add(uint64(len(commands)))
				w.state.batches.Add(1)
				w.state.recordLatency(time.Since(started))
				if w.metrics != nil {
					w.metrics.recordBatch(ctx, len(commands), time.Since(started))
				}
				if w.rateLimiter != nil && options.throttle {
					w.rateLimiter.OnSuccess(time.Now())
				}
			}
			return results, nil
		}
		overload := isRetryableOverload(err)
		if !overload && (options.record || !isRetryableCleanupError(err)) {
			return nil, err
		}
		if overload {
			w.state.overloads.Add(uint64(len(commands)))
			if w.metrics != nil {
				w.metrics.recordOverloadRetry(ctx, len(commands))
			}
			if w.rateLimiter != nil && options.throttle {
				w.rateLimiter.OnOverload(time.Now())
			}
		}
		timer := time.NewTimer(overloadBackoff(w.cfg, retry))
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
		retry++
	}
}

func (w *replayWorker) submitBatchAttempt(
	ctx context.Context,
	payloads [][]byte,
	commands int,
	throttle bool,
) ([]ingest.AppendResult, error) {
	if throttle && w.rateLimiter != nil {
		if err := w.rateLimiter.WaitN(ctx, commands); err != nil {
			return nil, err
		}
	}
	if w.limiter != nil {
		weight := int64(commands)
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
	started := time.Now()
	requestCtx, cancel := context.WithTimeout(ctx, w.cfg.requestTimeout)
	defer cancel()
	results, err := w.client.AppendBatchInto(requestCtx, payloads, w.resultBuf[:0])
	elapsed := time.Since(started)
	w.state.attempts.Add(uint64(commands))
	if w.metrics != nil {
		w.metrics.recordAttempt(ctx, commands, elapsed)
	}
	if err != nil {
		if isRetryableOverload(err) {
			return nil, errReplayOverload
		}
		w.state.errors.Add(uint64(commands))
		if w.metrics != nil {
			for range payloads {
				w.metrics.recordError(ctx)
			}
		}
		w.recordError(err, itchreplay.Message{})
		return nil, err
	}
	w.resultBuf = results[:0]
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

func isRetryableCleanupError(err error) bool {
	if isRetryableOverload(err) {
		return true
	}
	if err == nil {
		return false
	}
	message := strings.ToLower(err.Error())
	return strings.Contains(message, "connection reset") ||
		strings.Contains(message, "connection refused") ||
		strings.Contains(message, "broken pipe") ||
		strings.Contains(message, "i/o timeout") ||
		strings.Contains(message, "unexpected eof") ||
		strings.Contains(message, "service unavailable")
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
				w.state.passiveCancels.Add(1)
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
			w.state.activeCancels.Add(1)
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
			w.state.activeCancels.Add(1)
		case batchActionReplace:
			w.removeOrder(action.ref)
			if ok {
				w.state.cancels.Add(1)
				w.state.activeCancels.Add(1)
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
