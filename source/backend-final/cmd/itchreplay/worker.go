package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/eventstream"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/marketmodel"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/command"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/ingest"
	itchreplay "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/replay/itch"
	itchpartition "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/replay/partition"
	"github.com/sirupsen/logrus"
	"golang.org/x/sync/semaphore"
)

type replayJob struct {
	message itchreplay.Message
	reset   bool
	done    chan error
}

type liveOrder struct {
	exchangeID engine.OrderID
	userID     int64
	market     string
	price      engine.PriceTicks
	remaining  uint32
	bid        bool
	stock      string
}

type replayWorker struct {
	id             int
	cfg            config
	state          *runState
	metrics        *replayMetrics
	queue          chan replayJob
	partitionQueue *eventstream.Queue[replayJob]
	client         *ingest.Client
	orderIDs       *engine.OrderIDSequencer
	cpu            int

	scheduleMu    sync.Mutex
	scheduled     bool
	limiter       *semaphore.Weighted
	rateLimiter   *adaptiveRateLimiter
	discardQueued atomic.Bool

	orders       map[uint64]liveOrder
	liveRefs     []uint64
	evictAt      int
	leasedLive   int
	marketCounts map[string]int

	messageBuf  []itchreplay.Message
	planner     *batchPlanner
	encodeBuf   []byte
	payloads    [][]byte
	payloadCuts []int
	resultBuf   []ingest.AppendResult
}

func newReplayWorker(
	id int,
	cfg config,
	state *runState,
	metrics *replayMetrics,
) (*replayWorker, error) {
	orderIDs, err := engine.NewOrderIDSequencer(uint16(id + 1))
	if err != nil {
		return nil, err
	}
	queueSize := cfg.queueDepth / cfg.workers
	if queueSize < 1 {
		queueSize = 1
	}
	var queue chan replayJob
	var partitionQueue *eventstream.Queue[replayJob]
	cpu := -1
	if cfg.partitionPlan != nil {
		if id >= len(cfg.partitionPlan.Partitions) {
			return nil, fmt.Errorf(
				"worker %d has no partition in plan with %d partitions",
				id,
				len(cfg.partitionPlan.Partitions),
			)
		}
		partitionQueue = eventstream.New[replayJob](queueSize)
		cpu = cfg.partitionPlan.Partitions[id].CPU
	} else {
		queue = make(chan replayJob, queueSize)
	}
	orderCapacity := min(cfg.maxOutstandingPerWorker*2, 4_096)
	if orderCapacity < 1 {
		orderCapacity = 1
	}
	commandCapacity := cfg.maxBatchCommands
	if commandCapacity < 1 {
		commandCapacity = 1
	}
	return &replayWorker{
		id:             id,
		cfg:            cfg,
		state:          state,
		metrics:        metrics,
		queue:          queue,
		partitionQueue: partitionQueue,
		client:         &ingest.Client{Path: cfg.socket},
		orderIDs:       orderIDs,
		cpu:            cpu,
		orders:         make(map[uint64]liveOrder, orderCapacity),
		liveRefs:       make([]uint64, 0, orderCapacity),
		marketCounts:   make(map[string]int),
		messageBuf:     make([]itchreplay.Message, 0, cfg.batchSize),
		encodeBuf:      make([]byte, 0, commandCapacity*96),
		payloads:       make([][]byte, 0, commandCapacity),
		payloadCuts:    make([]int, 0, commandCapacity+1),
		resultBuf:      make([]ingest.AppendResult, 0, commandCapacity),
	}, nil
}

func (w *replayWorker) run(ctx context.Context) {
	defer func() {
		_ = w.client.Close()
	}()
	for {
		select {
		case <-ctx.Done():
			return
		case job, ok := <-w.queue:
			if !ok {
				return
			}
			w.state.queueDepth.Add(-1)
			resetDone, err := w.processQueuedBatch(ctx, job)
			if err != nil {
				if errors.Is(err, context.Canceled) ||
					errors.Is(err, context.DeadlineExceeded) && ctx.Err() != nil {
					return
				}
				w.recordError(err, itchreplay.Message{})
			}
			if resetDone != nil {
				resetDone <- w.cancelAll(ctx)
				close(resetDone)
			}
		}
	}
}

func (w *replayWorker) runPartition(ctx context.Context, started chan<- error) {
	defer func() {
		_ = w.client.Close()
	}()
	release := func() {}
	if w.cfg.pinCPUs {
		var err error
		release, err = itchpartition.PinCurrentGoroutine(w.cpu)
		if err != nil {
			w.state.errors.Add(1)
			started <- err
			return
		}
	}
	started <- nil
	defer release()

	for {
		job, ok := w.partitionQueue.Next(ctx)
		if !ok {
			return
		}
		resetDone, err := w.processPartitionBatch(ctx, job)
		if err != nil {
			if errors.Is(err, context.Canceled) ||
				errors.Is(err, context.DeadlineExceeded) && ctx.Err() != nil {
				return
			}
			w.recordError(err, itchreplay.Message{})
		}
		if resetDone != nil {
			w.discardQueued.Store(false)
			resetDone <- w.cancelAll(ctx)
			close(resetDone)
		}
	}
}

func (w *replayWorker) processQueuedBatch(
	ctx context.Context,
	first replayJob,
) (chan error, error) {
	return w.processBatch(ctx, first, false)
}

func (w *replayWorker) processPartitionBatch(
	ctx context.Context,
	first replayJob,
) (chan error, error) {
	return w.processBatch(ctx, first, true)
}

func (w *replayWorker) processBatch(
	ctx context.Context,
	first replayJob,
	partition bool,
) (chan error, error) {
	if first.reset {
		return first.done, nil
	}
	if cap(w.messageBuf) < w.cfg.batchSize {
		w.messageBuf = make([]itchreplay.Message, 0, w.cfg.batchSize)
	}
	messages := w.messageBuf[:0]
	defer func() {
		w.messageBuf = messages[:0]
	}()
	messages = append(messages, first.message)
	var resetDone chan error
	deadline := time.Now().Add(w.cfg.batchDelay)
	var timer *time.Timer
	if !partition {
		timer = time.NewTimer(w.cfg.batchDelay)
		defer timer.Stop()
	}

collect:
	for len(messages) < w.cfg.batchSize {
		if partition {
			job, ok := w.partitionQueue.NextBefore(ctx, deadline)
			if !ok {
				if err := ctx.Err(); err != nil {
					return resetDone, err
				}
				break collect
			}
			if job.reset {
				resetDone = job.done
				break collect
			}
			messages = append(messages, job.message)
			continue
		}
		select {
		case job, ok := <-w.queue:
			if !ok {
				break collect
			}
			w.state.queueDepth.Add(-1)
			if job.reset {
				resetDone = job.done
				break collect
			}
			messages = append(messages, job.message)
		case <-timer.C:
			break collect
		case <-ctx.Done():
			return resetDone, ctx.Err()
		}
	}

	if partition && w.discardQueued.Load() {
		messages = messages[:0]
	}
	if len(messages) == 0 {
		return resetDone, nil
	}
	err := w.handleBatch(ctx, messages)
	return resetDone, err
}

func (w *replayWorker) handle(ctx context.Context, message itchreplay.Message) error {
	switch message.Type {
	case itchreplay.MessageAddNoMPID, itchreplay.MessageAddMPID:
		return w.handleAdd(ctx, message)
	case itchreplay.MessageExecute, itchreplay.MessageExecuteAt:
		return w.handleExecute(ctx, message)
	case itchreplay.MessageCancel:
		return w.handleCancel(ctx, message)
	case itchreplay.MessageDelete:
		return w.handleDelete(ctx, message)
	case itchreplay.MessageReplace:
		return w.handleReplace(ctx, message)
	default:
		return nil
	}
}

func (w *replayWorker) handleAdd(ctx context.Context, message itchreplay.Message) error {
	if message.Shares == 0 || message.Price == 0 {
		w.state.skipped.Add(1)
		return nil
	}
	if _, exists := w.orders[message.OrderRef]; exists {
		w.state.skipped.Add(1)
		return nil
	}
	market := w.marketFor(message.Stock, message.StockLocate)
	w.makeRoom(ctx, market, w.cfg.maxOutstandingForMarket(message.StockLocate))
	order, ok := w.place(
		ctx,
		w.userFor(message.OrderRef, 0),
		message.Side == 'B',
		message.Shares,
		priceTicks(message.Price),
		market,
		engine.TimeInForceGTC,
	)
	if !ok {
		return nil
	}
	order.stock = message.Stock
	w.addOrder(message.OrderRef, order)
	w.state.placements.Add(1)
	w.compactLiveRefs()
	return nil
}

func (w *replayWorker) handleExecute(ctx context.Context, message itchreplay.Message) error {
	order, ok := w.orders[message.OrderRef]
	if !ok {
		w.state.skipped.Add(1)
		return nil
	}
	shares := message.Shares
	if shares > order.remaining {
		shares = order.remaining
	}
	if shares == 0 {
		return nil
	}
	price := order.price
	if message.Price > 0 {
		price = priceTicks(message.Price)
	}
	taker := w.takerUser(order.userID)
	if _, ok := w.place(
		ctx,
		taker,
		!order.bid,
		shares,
		price,
		order.market,
		engine.TimeInForceIOC,
	); ok {
		w.state.executions.Add(1)
		order.remaining -= shares
		if order.remaining == 0 {
			w.removeOrder(message.OrderRef)
		} else {
			w.orders[message.OrderRef] = order
		}
	}
	return nil
}

func (w *replayWorker) handleCancel(ctx context.Context, message itchreplay.Message) error {
	order, ok := w.orders[message.OrderRef]
	if !ok {
		w.state.skipped.Add(1)
		return nil
	}
	remaining := order.remaining
	if message.Shares > 0 {
		if message.Shares >= remaining {
			remaining = 0
		} else {
			remaining -= message.Shares
		}
	}
	w.removeOrder(message.OrderRef)
	if err := w.cancel(ctx, order); err != nil {
		return err
	}
	if remaining > 0 && message.Type == itchreplay.MessageCancel {
		if replacement, placed := w.place(
			ctx,
			order.userID,
			order.bid,
			remaining,
			order.price,
			order.market,
			engine.TimeInForceGTC,
		); placed {
			w.addOrder(message.OrderRef, replacement)
			w.state.placements.Add(1)
		}
	}
	w.state.cancels.Add(1)
	w.state.activeCancels.Add(1)
	return nil
}

func (w *replayWorker) handleDelete(ctx context.Context, message itchreplay.Message) error {
	order, ok := w.orders[message.OrderRef]
	if !ok {
		w.state.skipped.Add(1)
		return nil
	}
	w.removeOrder(message.OrderRef)
	if err := w.cancel(ctx, order); err != nil {
		return err
	}
	w.state.cancels.Add(1)
	w.state.activeCancels.Add(1)
	return nil
}

func (w *replayWorker) handleReplace(ctx context.Context, message itchreplay.Message) error {
	old, ok := w.orders[message.OrderRef]
	if !ok {
		w.state.skipped.Add(1)
		return nil
	}
	w.removeOrder(message.OrderRef)
	if err := w.cancel(ctx, old); err == nil {
		w.state.cancels.Add(1)
		w.state.activeCancels.Add(1)
	}
	price := old.price
	if message.Price > 0 {
		price = priceTicks(message.Price)
	}
	order, ok := w.place(
		ctx,
		old.userID,
		old.bid,
		message.Shares,
		price,
		old.market,
		engine.TimeInForceGTC,
	)
	if !ok {
		return nil
	}
	order.stock = old.stock
	w.addOrder(message.NewOrderRef, order)
	w.state.placements.Add(1)
	w.state.replaces.Add(1)
	w.compactLiveRefs()
	return nil
}

func (w *replayWorker) place(
	ctx context.Context,
	userID int64,
	bid bool,
	shares uint32,
	price engine.PriceTicks,
	market string,
	timeInForce engine.TimeInForce,
) (liveOrder, bool) {
	cmd, order, err := w.makePlaceCommand(userID, bid, shares, price, market, timeInForce)
	if err != nil {
		return liveOrder{}, false
	}
	if err := w.submit(ctx, cmd); err != nil {
		return liveOrder{}, false
	}
	return order, true
}

func (w *replayWorker) makePlaceCommand(
	userID int64,
	bid bool,
	shares uint32,
	price engine.PriceTicks,
	market string,
	timeInForce engine.TimeInForce,
) (command.Command, liveOrder, error) {
	if shares == 0 || price == 0 {
		w.state.skipped.Add(1)
		return command.Command{}, liveOrder{}, fmt.Errorf("invalid order price or size")
	}
	orderID, err := w.orderIDs.NextOrderID()
	if err != nil {
		w.state.errors.Add(1)
		if w.metrics != nil {
			w.metrics.recordError(context.Background())
		}
		w.recordError(err, itchreplay.Message{})
		return command.Command{}, liveOrder{}, err
	}
	size := int64(shares)
	if size > w.cfg.maxSharesPerOrder {
		size = w.cfg.maxSharesPerOrder
	}
	sizeTicks := size * 100_000_000 * w.cfg.sizeMultiplier
	if sizeTicks <= 0 || sizeTicks > 1<<62 {
		w.state.skipped.Add(1)
		return command.Command{}, liveOrder{}, fmt.Errorf("invalid order size")
	}
	cmd := command.Command{
		Kind:         command.KindPlaceLimit,
		Market:       market,
		OrderID:      orderID,
		UserID:       userID,
		Size:         engine.QtyLots(sizeTicks),
		Price:        price,
		Bid:          bid,
		QuantityUnit: engine.QuantityUnitBase,
		TimeInForce:  timeInForce,
		PriceScale:   8,
		QtyScale:     8,
		QuoteScale:   6,
		ScaleVersion: 1,
	}
	return cmd, liveOrder{
		exchangeID: orderID,
		userID:     cmd.UserID,
		market:     market,
		price:      cmd.Price,
		remaining:  uint32(size),
		bid:        bid,
	}, nil
}

func (w *replayWorker) cancel(ctx context.Context, order liveOrder) error {
	return w.submit(ctx, command.Command{
		Kind:    command.KindCancel,
		Market:  order.market,
		OrderID: order.exchangeID,
		UserID:  order.userID,
	})
}

func (w *replayWorker) submit(ctx context.Context, cmd command.Command) error {
	results, err := w.submitBatch(ctx, []command.Command{cmd})
	if err != nil {
		return err
	}
	if len(results) == 0 {
		return fmt.Errorf("ordered command returned no result")
	}
	if results[0].Err != nil {
		return results[0].Err
	}
	return nil
}

func isOrderNotFound(err error) bool {
	if err == nil {
		return false
	}
	message := strings.ToLower(err.Error())
	return strings.Contains(message, "order not found") ||
		(strings.Contains(message, "order ") && strings.Contains(message, " not found"))
}

func (w *replayWorker) makeRoom(ctx context.Context, market string, marketLimit int) {
	w.compactLiveRefs()
	for w.marketCounts[market] >= marketLimit {
		if !w.evictOne(ctx, market) {
			return
		}
	}
	for w.state.liveOrders.Load() >= int64(w.cfg.maxOutstanding) {
		if !w.evictOne(ctx, "") {
			return
		}
	}
	for len(w.orders) >= w.cfg.maxOutstandingPerWorker {
		if !w.evictOne(ctx, "") {
			return
		}
	}
}

func (w *replayWorker) evictOne(ctx context.Context, market string) bool {
	for attempt := 0; attempt < len(w.liveRefs); attempt++ {
		if w.evictAt >= len(w.liveRefs) {
			w.evictAt = 0
		}
		ref := w.liveRefs[w.evictAt]
		w.evictAt++
		order, ok := w.orders[ref]
		if !ok {
			continue
		}
		if market != "" && order.market != market {
			continue
		}
		w.removeOrder(ref)
		if err := w.cancel(ctx, order); err != nil {
			w.recordError(err, itchreplay.Message{})
		} else {
			w.state.cancels.Add(1)
			w.state.passiveCancels.Add(1)
		}
		return true
	}
	return false
}

func (w *replayWorker) ensureGlobalRoom(desired int) bool {
	if w.state == nil {
		return desired <= w.cfg.maxOutstanding
	}
	if desired <= w.leasedLive {
		return w.state.plannedLive.Load() <= int64(w.cfg.maxOutstanding)
	}
	needed := desired - w.leasedLive
	chunk := min(64, max(0, w.cfg.maxOutstanding/16))
	request := max(needed, chunk)
	granted := w.state.tryReserveLive(request, w.cfg.maxOutstanding)
	w.leasedLive += granted
	return desired <= w.leasedLive
}

func (w *replayWorker) syncGlobalLease() {
	if w.state == nil {
		w.leasedLive = len(w.orders)
		return
	}
	live := len(w.orders)
	if w.leasedLive > live {
		w.state.releaseLive(w.leasedLive - live)
		w.leasedLive = live
	} else if w.leasedLive < live {
		w.state.plannedLive.Add(int64(live - w.leasedLive))
		w.leasedLive = live
	}
}

func (w *replayWorker) addOrder(ref uint64, order liveOrder) {
	if _, exists := w.orders[ref]; exists {
		return
	}
	if w.marketCounts == nil {
		w.marketCounts = make(map[string]int)
	}
	w.orders[ref] = order
	w.marketCounts[order.market]++
	w.liveRefs = append(w.liveRefs, ref)
	w.state.liveOrders.Add(1)
	if len(w.orders) > w.leasedLive {
		w.state.plannedLive.Add(int64(len(w.orders) - w.leasedLive))
		w.leasedLive = len(w.orders)
	}
}

func (w *replayWorker) removeOrder(ref uint64) {
	order, ok := w.orders[ref]
	if !ok {
		return
	}
	delete(w.orders, ref)
	if w.marketCounts[order.market] <= 1 {
		delete(w.marketCounts, order.market)
	} else {
		w.marketCounts[order.market]--
	}
	w.state.liveOrders.Add(-1)
}

func (w *replayWorker) compactLiveRefs() {
	// Keep the append-only reference index proportional to the current live
	// set. The previous fixed 4x cap allowed high-churn partitions to retain
	// hundreds of thousands of dead refs before compacting.
	limit := len(w.orders)*2 + 1_024
	if limit < 4_096 {
		limit = 4_096
	}
	if len(w.liveRefs) <= limit {
		return
	}
	active := w.liveRefs[:0]
	for _, ref := range w.liveRefs {
		if _, ok := w.orders[ref]; ok {
			active = append(active, ref)
		}
	}
	w.liveRefs = active
	w.evictAt = 0
}

func (w *replayWorker) dropQueued() {
	if w.partitionQueue != nil {
		w.discardQueued.Store(true)
		return
	}
	for {
		select {
		case _, ok := <-w.queue:
			if !ok {
				return
			}
			w.state.queueDepth.Add(-1)
		default:
			return
		}
	}
}

func (w *replayWorker) queued() int64 {
	if w.partitionQueue != nil {
		return int64(w.partitionQueue.Len())
	}
	return int64(len(w.queue))
}

func (w *replayWorker) cancelAll(ctx context.Context) error {
	if len(w.orders) == 0 {
		w.liveRefs = w.liveRefs[:0]
		w.evictAt = 0
		return nil
	}
	commands := make([]command.Command, 0, len(w.orders))
	refs := make([]uint64, 0, len(w.orders))
	seen := make(map[uint64]struct{}, len(w.orders))
	for _, ref := range w.liveRefs {
		if _, ok := seen[ref]; ok {
			continue
		}
		order, ok := w.orders[ref]
		if !ok {
			continue
		}
		seen[ref] = struct{}{}
		commands = append(commands, command.Command{
			Kind:    command.KindCancel,
			Market:  order.market,
			OrderID: order.exchangeID,
			UserID:  order.userID,
		})
		refs = append(refs, ref)
	}
	for ref, order := range w.orders {
		if _, ok := seen[ref]; ok {
			continue
		}
		commands = append(commands, command.Command{
			Kind:    command.KindCancel,
			Market:  order.market,
			OrderID: order.exchangeID,
			UserID:  order.userID,
		})
		refs = append(refs, ref)
	}
	chunkSize := min(w.cfg.batchSize, w.cfg.maxBatchCommands)
	if chunkSize <= 0 {
		chunkSize = 1
	}
	var cleanupErrors []error
	for start := 0; start < len(commands); start += chunkSize {
		end := min(start+chunkSize, len(commands))
		results, err := w.submitBatchForCleanup(ctx, commands[start:end])
		if err != nil {
			w.recordError(err, itchreplay.Message{})
			cleanupErrors = append(cleanupErrors, fmt.Errorf(
				"cancel orders %d:%d: %w",
				start,
				end,
				err,
			))
			continue
		}
		for i := start; i < end; i++ {
			resultIndex := i - start
			ref := refs[i]
			if resultIndex >= len(results) {
				err := fmt.Errorf("missing cleanup result for order reference %d", ref)
				w.state.errors.Add(1)
				if w.metrics != nil {
					w.metrics.recordError(ctx)
				}
				w.recordError(err, itchreplay.Message{})
				cleanupErrors = append(cleanupErrors, err)
				continue
			}
			if results[resultIndex].Err != nil {
				w.recordError(results[resultIndex].Err, itchreplay.Message{})
				cleanupErrors = append(cleanupErrors, fmt.Errorf(
					"cancel order reference %d: %w",
					ref,
					results[resultIndex].Err,
				))
				continue
			}
			if _, ok := w.orders[ref]; !ok {
				continue
			}
			w.removeOrder(ref)
			w.state.cancels.Add(1)
			w.state.cleanupCancels.Add(1)
		}
	}
	w.compactLiveRefs()
	w.syncGlobalLease()
	if len(w.orders) == 0 {
		w.orders = make(map[uint64]liveOrder, min(w.cfg.maxOutstandingPerWorker*2, 256))
		w.marketCounts = make(map[string]int)
		w.liveRefs = w.liveRefs[:0]
		w.evictAt = 0
	}
	return errors.Join(cleanupErrors...)
}

func (w *replayWorker) marketFor(stock string, locate uint16) string {
	if market, ok := w.cfg.marketByStock[stock]; ok {
		return market
	}
	if stock != "" && w.cfg.quote != "" {
		if market, err := marketmodel.MarketNameForStock(stock, locate, w.cfg.quote); err == nil {
			if _, ok := w.cfg.marketByName[market]; ok {
				return market
			}
		}
	}
	return w.cfg.markets[int(locate)%len(w.cfg.markets)]
}

func (w *replayWorker) userFor(orderRef uint64, offset int) int64 {
	index := int((orderRef + uint64(offset)) % uint64(len(w.cfg.userIDs)))
	return w.cfg.userIDs[index]
}

func (w *replayWorker) takerUser(makerUser int64) int64 {
	for _, userID := range w.cfg.userIDs {
		if userID != makerUser {
			return userID
		}
	}
	return makerUser
}

func (w *replayWorker) recordError(err error, message itchreplay.Message) {
	if err == nil {
		return
	}
	class := replayErrorClass(err)
	if !w.state.shouldLogError(class, time.Now()) {
		return
	}
	logrus.WithError(err).WithFields(logrus.Fields{
		"error_class": class,
		"worker":      w.id,
		"type":        string(message.Type),
		"ref":         message.OrderRef,
	}).Warn("NASDAQ replay command failed")
}

func replayErrorClass(err error) string {
	if err == nil {
		return "none"
	}
	message := strings.ToLower(err.Error())
	switch {
	case strings.Contains(message, "projection overloaded"):
		return "projection_overloaded"
	case strings.Contains(message, "sequencer: overloaded"),
		strings.Contains(message, "in-flight limit reached"),
		strings.Contains(message, "ingress queue full"):
		return "sequencer_overloaded"
	case strings.Contains(message, "order not found"),
		strings.Contains(message, "order ") && strings.Contains(message, " not found"):
		return "order_not_found"
	case strings.Contains(message, "reservation not found"):
		return "reservation_not_found"
	case strings.Contains(message, "operation not found"):
		return "operation_not_found"
	case strings.Contains(message, "context deadline exceeded"):
		return "deadline_exceeded"
	case strings.Contains(message, "connection refused"):
		return "connection_refused"
	case strings.Contains(message, "i/o timeout"):
		return "io_timeout"
	default:
		if len(message) > 80 {
			message = message[:80]
		}
		return message
	}
}

func priceTicks(price uint32) engine.PriceTicks {
	return engine.PriceTicks(int64(price) * 10_000)
}

func runWorkers(
	ctx context.Context,
	cfg config,
	state *runState,
	metrics *replayMetrics,
) ([]*replayWorker, *workerScheduler, error) {
	workers := make([]*replayWorker, cfg.workers)
	for index := range workers {
		worker, err := newReplayWorker(index, cfg, state, metrics)
		if err != nil {
			return nil, nil, fmt.Errorf("create replay worker %d: %w", index, err)
		}
		workers[index] = worker
	}
	if cfg.partitionPlan != nil {
		scheduler, err := newPartitionScheduler(ctx, cfg, state, workers)
		if err != nil {
			return workers, scheduler, err
		}
		return workers, scheduler, nil
	}
	return workers, newWorkerScheduler(ctx, cfg, state, workers), nil
}
