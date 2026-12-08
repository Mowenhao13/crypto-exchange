package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/marketmodel"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/command"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/ingest"
	itchreplay "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/replay/itch"
	"github.com/sirupsen/logrus"
)

type replayJob struct {
	message itchreplay.Message
	reset   bool
	done    chan struct{}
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
	id       int
	cfg      config
	state    *runState
	metrics  *replayMetrics
	queue    chan replayJob
	client   *ingest.Client
	orderIDs *engine.OrderIDSequencer

	orders   map[uint64]liveOrder
	liveRefs []uint64
	evictAt  int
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
	return &replayWorker{
		id:       id,
		cfg:      cfg,
		state:    state,
		metrics:  metrics,
		queue:    make(chan replayJob, queueSize),
		client:   &ingest.Client{Path: cfg.socket},
		orderIDs: orderIDs,
		orders:   make(map[uint64]liveOrder, cfg.maxOutstandingPerWorker*2),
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
			if job.reset {
				w.cancelAll(ctx)
				if job.done != nil {
					close(job.done)
				}
				continue
			}
			if err := w.handle(ctx, job.message); err != nil {
				if errors.Is(err, context.Canceled) ||
					errors.Is(err, context.DeadlineExceeded) && ctx.Err() != nil {
					return
				}
				w.recordError(err, job.message)
			}
		}
	}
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
	w.makeRoom(ctx)
	order, ok := w.place(
		ctx,
		w.userFor(message.OrderRef, 0),
		message.Side == 'B',
		message.Shares,
		priceTicks(message.Price),
		w.marketFor(message.Stock, message.StockLocate),
		engine.TimeInForceGTC,
	)
	if !ok {
		return nil
	}
	order.stock = message.Stock
	w.orders[message.OrderRef] = order
	w.liveRefs = append(w.liveRefs, message.OrderRef)
	w.state.liveOrders.Add(1)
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
			w.orders[message.OrderRef] = replacement
			w.liveRefs = append(w.liveRefs, message.OrderRef)
			w.state.liveOrders.Add(1)
			w.state.placements.Add(1)
		}
	}
	w.state.cancels.Add(1)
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
	return nil
}

func (w *replayWorker) handleReplace(ctx context.Context, message itchreplay.Message) error {
	old, ok := w.orders[message.OrderRef]
	if !ok {
		w.state.skipped.Add(1)
		return nil
	}
	w.removeOrder(message.OrderRef)
	_ = w.cancel(ctx, old)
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
	w.orders[message.NewOrderRef] = order
	w.liveRefs = append(w.liveRefs, message.NewOrderRef)
	w.state.liveOrders.Add(1)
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
	if shares == 0 || price == 0 {
		w.state.skipped.Add(1)
		return liveOrder{}, false
	}
	orderID, err := w.orderIDs.NextOrderID()
	if err != nil {
		w.state.errors.Add(1)
		if w.metrics != nil {
			w.metrics.recordError(context.Background())
		}
		w.recordError(err, itchreplay.Message{})
		return liveOrder{}, false
	}
	size := int64(shares)
	if size > w.cfg.maxSharesPerOrder {
		size = w.cfg.maxSharesPerOrder
	}
	sizeTicks := size * 100_000_000 * w.cfg.sizeMultiplier
	if sizeTicks <= 0 || sizeTicks > 1<<62 {
		w.state.skipped.Add(1)
		return liveOrder{}, false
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
	if err := w.submit(ctx, cmd); err != nil {
		return liveOrder{}, false
	}
	return liveOrder{
		exchangeID: orderID,
		userID:     cmd.UserID,
		market:     market,
		price:      cmd.Price,
		remaining:  uint32(size),
		bid:        bid,
	}, true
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
	if cmd.Timestamp == 0 {
		cmd.Timestamp = time.Now().UnixNano()
	}
	payload, err := command.Encode(cmd)
	if err != nil {
		w.state.skipped.Add(1)
		return err
	}
	requestCtx, cancel := context.WithTimeout(ctx, w.cfg.requestTimeout)
	defer cancel()
	started := time.Now()
	_, err = w.client.Append(requestCtx, payload)
	w.state.recordLatency(time.Since(started))
	w.state.commands.Add(1)
	if w.metrics != nil {
		w.metrics.recordCommand(ctx, time.Since(started))
	}
	if err != nil {
		if isOrderNotFound(err) {
			w.state.skipped.Add(1)
			return nil
		}
		w.state.errors.Add(1)
		w.metrics.recordError(ctx)
	}
	return err
}

func isOrderNotFound(err error) bool {
	return err != nil && strings.Contains(strings.ToLower(err.Error()), "order not found")
}

func (w *replayWorker) makeRoom(ctx context.Context) {
	if len(w.orders) < w.cfg.maxOutstandingPerWorker {
		return
	}
	w.compactLiveRefs()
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
		w.removeOrder(ref)
		if err := w.cancel(ctx, order); err != nil {
			w.recordError(err, itchreplay.Message{})
		} else {
			w.state.cancels.Add(1)
		}
		return
	}
}

func (w *replayWorker) removeOrder(ref uint64) {
	if _, ok := w.orders[ref]; !ok {
		return
	}
	delete(w.orders, ref)
	w.state.liveOrders.Add(-1)
}

func (w *replayWorker) compactLiveRefs() {
	if len(w.liveRefs) <= w.cfg.maxOutstandingPerWorker*4 {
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

func (w *replayWorker) cancelAll(ctx context.Context) {
	count := len(w.orders)
	for ref, order := range w.orders {
		if err := w.cancel(ctx, order); err != nil {
			w.recordError(err, itchreplay.Message{})
		} else {
			w.state.cancels.Add(1)
		}
		delete(w.orders, ref)
	}
	w.state.liveOrders.Add(-int64(count))
	w.orders = make(map[uint64]liveOrder, w.cfg.maxOutstandingPerWorker*2)
	w.liveRefs = w.liveRefs[:0]
	w.evictAt = 0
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
	if w.state.errors.Load()%1000 == 0 {
		logrus.WithError(err).WithFields(logrus.Fields{
			"worker": w.id,
			"type":   string(message.Type),
			"ref":    message.OrderRef,
		}).Warn("NASDAQ replay command failed")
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
) ([]*replayWorker, *sync.WaitGroup, error) {
	workers := make([]*replayWorker, cfg.workers)
	var wg sync.WaitGroup
	for index := range workers {
		worker, err := newReplayWorker(index, cfg, state, metrics)
		if err != nil {
			return nil, nil, fmt.Errorf("create replay worker %d: %w", index, err)
		}
		workers[index] = worker
		wg.Add(1)
		go func(worker *replayWorker) {
			defer wg.Done()
			worker.run(ctx)
		}(worker)
	}
	return workers, &wg, nil
}
