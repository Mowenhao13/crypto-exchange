package httpapi

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/clearing"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/eventrouter"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/eventstream"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/marketdata"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/messaging/kafka"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/command"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/ingest"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/outbox"
	snapshotstore "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/snapshot"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/wal"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/privatedata"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/sequencer"
	"github.com/sirupsen/logrus"
)

const (
	eventQueueCapacity           = 4_096
	downstreamEventQueueCapacity = 4_096
	defaultOrderPoolCapacity     = 65_536
	defaultSnapshotPeriod        = time.Hour
)

type exchangeRuntime struct {
	journal     *command.Journal
	sequencer   *sequencer.Sequencer
	ingest      *ingest.Server
	outboxes    map[Market]*outbox.Outbox
	snapshots   map[Market]*snapshotstore.Store
	dispatchers []*kafka.Dispatcher
	marketData  *marketdata.Aggregator

	cancel context.CancelFunc
	wg     sync.WaitGroup
}

type snapshotTruncator struct {
	mu      sync.Mutex
	journal *command.Journal
	stores  map[Market]*snapshotstore.Store
}

func openExchangeRuntime(
	orderIDs *engine.OrderIDSequencer,
	accounts *account.Service,
	tradePublisher kafka.EventPublisher,
	privateData *privatedata.Hub,
) (map[Market]*engine.Orderbook, *exchangeRuntime, error) {
	dataDir := exchangeDataDir()
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return nil, nil, fmt.Errorf("gateway: create data directory: %w", err)
	}

	walOptions, err := exchangeWALOptions()
	if err != nil {
		return nil, nil, err
	}
	orderPoolCapacity, err := exchangeOrderPoolCapacity()
	if err != nil {
		return nil, nil, err
	}
	journal, err := command.Open(filepath.Join(dataDir, "wal", "commands"), walOptions)
	if err != nil {
		return nil, nil, err
	}
	runtime := &exchangeRuntime{
		journal:    journal,
		outboxes:   make(map[Market]*outbox.Outbox),
		snapshots:  make(map[Market]*snapshotstore.Store),
		marketData: marketdata.NewAggregator(marketdata.Options{}),
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = runtime.close()
		}
	}()

	ctx, cancel := context.WithCancel(context.Background())
	runtime.cancel = cancel
	books := make(map[Market]*engine.Orderbook)
	stores := make(map[Market]*snapshotstore.Store)
	initialIndexes := make(map[string]uint64)
	truncator := &snapshotTruncator{journal: journal, stores: stores}
	var privateProjector *privatedata.Projector
	if privateData != nil {
		privateProjector = privatedata.NewProjector(privateData)
	}
	for _, market := range []Market{MarketETH, MarketBTC} {
		book := engine.NewOrderbookWithOptions(engine.OrderbookOptions{
			KeepTrades:        true,
			OrderPoolCapacity: orderPoolCapacity,
		})
		store, err := snapshotstore.NewStore(filepath.Join(dataDir, "snapshots", marketDir(market)))
		if err != nil {
			return nil, nil, err
		}
		runtime.snapshots[market] = store
		lastApplied, err := recoverMarket(journal, store, string(market), book, orderIDs)
		if err != nil {
			return nil, nil, err
		}
		queue := engine.NewEventQueue(eventQueueCapacity)
		if err := book.SetEventQueue(string(market), queue); err != nil {
			return nil, nil, err
		}
		if err := runtime.marketData.Seed(string(market), book); err != nil {
			return nil, nil, err
		}
		marketOutbox, err := outbox.Open(filepath.Join(dataDir, "outbox", marketDir(market)), outbox.Options{})
		if err != nil {
			return nil, nil, err
		}
		if err := observeOutboxTradeIDs(orderIDs, marketOutbox); err != nil {
			return nil, nil, fmt.Errorf("gateway: observe %s outbox trade IDs: %w", market, err)
		}
		runtime.outboxes[market] = marketOutbox
		marketDataQueue := eventstream.New[engine.Event](downstreamEventQueueCapacity)
		outboxQueue := eventstream.New[engine.Event](downstreamEventQueueCapacity)
		privateDataQueue := eventstream.New[engine.Event](downstreamEventQueueCapacity)
		marketName := string(market)
		router, err := eventrouter.New(
			marketName,
			queue,
			marketDataQueue,
			outboxQueue,
			privateDataQueue,
			orderIDs,
			eventrouter.Options{
				OnError: func(err error) {
					logrus.WithError(err).WithField("market", marketName).Error("event router failed")
				},
			},
		)
		if err != nil {
			return nil, nil, err
		}
		if tradePublisher != nil {
			dispatcher, err := kafka.NewDispatcher(
				string(market),
				marketOutbox,
				tradePublisher,
				kafka.DispatcherOptions{
					CursorName: "kafka-trade-events-" + strings.ToLower(string(market)),
				},
			)
			if err != nil {
				return nil, nil, err
			}
			runtime.dispatchers = append(runtime.dispatchers, dispatcher)
			runtime.wg.Add(1)
			go func(market Market, dispatcher *kafka.Dispatcher) {
				defer runtime.wg.Done()
				runTradeDispatcher(ctx, market, dispatcher)
			}(market, dispatcher)
		}
		runtime.wg.Add(4)
		go func(
			router *eventrouter.Router,
		) {
			defer runtime.wg.Done()
			router.Run(ctx)
		}(router)
		go func(
			market Market,
			marketDataQueue *eventstream.Queue[engine.Event],
			aggregator *marketdata.Aggregator,
		) {
			defer runtime.wg.Done()
			runMarketDataConsumer(ctx, market, marketDataQueue, aggregator)
		}(market, marketDataQueue, runtime.marketData)
		go func(
			market Market,
			outboxQueue *eventstream.Queue[engine.Event],
			marketOutbox *outbox.Outbox,
		) {
			defer runtime.wg.Done()
			runOutboxConsumer(ctx, market, outboxQueue, marketOutbox)
		}(market, outboxQueue, marketOutbox)
		go func(
			privateDataQueue *eventstream.Queue[engine.Event],
			projector *privatedata.Projector,
		) {
			defer runtime.wg.Done()
			runPrivateDataConsumer(ctx, privateDataQueue, projector)
		}(privateDataQueue, privateProjector)
		clearingOptions := clearing.Options{}
		if privateData != nil && privateProjector != nil {
			clearingOptions.OnBalanceChanged = privateData.PublishBalance
		}
		consumer, err := clearing.NewConsumer(accounts, clearingOptions)
		if err != nil {
			return nil, nil, err
		}
		runtime.wg.Add(1)
		go func(market Market, consumer *clearing.Consumer, marketOutbox *outbox.Outbox) {
			defer runtime.wg.Done()
			runClearingConsumer(ctx, market, consumer, marketOutbox)
		}(market, consumer, marketOutbox)

		books[market] = book
		stores[market] = store
		initialIndexes[string(market)] = lastApplied
	}

	marketSequencer, err := sequencer.New(
		journal,
		bookMapByName(books),
		sequencer.Options{InitialIndexes: initialIndexes},
	)
	if err != nil {
		return nil, nil, err
	}
	runtime.sequencer = marketSequencer

	interval, err := snapshotInterval()
	if err != nil {
		return nil, nil, err
	}
	for market, book := range books {
		worker, ok := marketSequencer.Market(string(market))
		if !ok {
			return nil, nil, fmt.Errorf("gateway: market %s missing from sequencer", market)
		}
		manager := &snapshotstore.Manager{
			Market:   string(market),
			Book:     book,
			Sequence: worker,
			Store:    stores[market],
			Interval: interval,
			Gate:     worker.Gate(),
			AfterCapture: func(snapshot snapshotstore.Snapshot) error {
				return truncator.afterCapture(snapshot)
			},
		}
		runtime.wg.Add(1)
		go func(manager *snapshotstore.Manager) {
			defer runtime.wg.Done()
			runSnapshotManager(ctx, manager)
		}(manager)
	}

	cleanup = false
	return books, runtime, nil
}

func runTradeDispatcher(ctx context.Context, market Market, dispatcher *kafka.Dispatcher) {
	for {
		err := dispatcher.Run(ctx)
		if errors.Is(err, context.Canceled) || ctx.Err() != nil {
			return
		}
		logrus.WithError(err).WithField("market", market).Error("Kafka trade dispatcher stopped")
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

func (r *exchangeRuntime) startIngest(dataDir string, appender ingest.Appender) error {
	socketPath, enabled, err := ingestSocketPath(dataDir)
	if err != nil {
		return err
	}
	if !enabled {
		return nil
	}
	server, err := ingest.NewServer(socketPath, appender)
	if err != nil {
		return err
	}
	r.ingest = server
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		if err := server.Serve(); err != nil {
			logrus.WithError(err).Error("UDS command collector stopped")
		}
	}()
	return nil
}

func runClearingConsumer(
	ctx context.Context,
	market Market,
	consumer *clearing.Consumer,
	marketOutbox *outbox.Outbox,
) {
	for {
		err := consumer.Run(ctx, marketOutbox)
		if errors.Is(err, context.Canceled) {
			return
		}
		if err != nil {
			logrus.WithError(err).WithField("market", market).Error("clearing consumer failed")
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

func (t *snapshotTruncator) afterCapture(_ snapshotstore.Snapshot) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	minimum := ^uint64(0)
	for _, store := range t.stores {
		snapshot, err := store.Load()
		if errors.Is(err, snapshotstore.ErrNoSnapshot) {
			return nil
		}
		if err != nil {
			return err
		}
		if snapshot.WALIndex < minimum {
			minimum = snapshot.WALIndex
		}
	}
	if minimum == 0 || minimum == ^uint64(0) {
		return nil
	}
	return t.journal.TruncateBefore(minimum + 1)
}

func recoverMarket(
	journal *command.Journal,
	store *snapshotstore.Store,
	market string,
	book *engine.Orderbook,
	orderIDs *engine.OrderIDSequencer,
) (uint64, error) {
	baseIndex, err := journal.BaseIndex()
	if err != nil {
		return 0, err
	}
	var lastApplied uint64
	snapshot, err := store.Load()
	switch {
	case err == nil:
		if snapshot.Market != market {
			return 0, fmt.Errorf("gateway: snapshot market %q, want %q", snapshot.Market, market)
		}
		if err := book.Restore(snapshot.Book); err != nil {
			return 0, fmt.Errorf("gateway: restore %s snapshot: %w", market, err)
		}
		for _, levels := range [][]engine.BookLevel{snapshot.Book.Asks, snapshot.Book.Bids} {
			for _, level := range levels {
				for _, order := range level.Orders {
					if err := orderIDs.Observe(order.ID); err != nil {
						return 0, fmt.Errorf("gateway: observe snapshot order ID: %w", err)
					}
				}
			}
		}
		lastApplied = snapshot.WALIndex
	case errors.Is(err, snapshotstore.ErrNoSnapshot):
		if baseIndex > 1 {
			return 0, fmt.Errorf(
				"gateway: %s has no snapshot but WAL base is %d",
				market,
				baseIndex,
			)
		}
	default:
		return 0, err
	}

	if err := journal.ReplayFrom(1, func(_ uint64, cmd command.Command) error {
		return orderIDs.Observe(cmd.OrderID)
	}); err != nil {
		return 0, fmt.Errorf("gateway: observe recovered order IDs: %w", err)
	}
	if lastApplied == ^uint64(0) {
		return 0, fmt.Errorf("gateway: WAL index exhausted")
	}
	if lastApplied+1 < baseIndex {
		return 0, fmt.Errorf(
			"gateway: %s snapshot index %d predates WAL base %d",
			market,
			lastApplied,
			baseIndex,
		)
	}
	if err := journal.ReplayMarketFrom(
		lastApplied+1,
		market,
		book,
		func(index uint64, cmd command.Command, applyErr error) error {
			lastApplied = index
			if applyErr != nil {
				logrus.WithError(applyErr).WithFields(logrus.Fields{
					"market":   market,
					"walIndex": index,
					"orderID":  cmd.OrderID,
				}).Warn("deterministic command rejection during recovery")
			}
			return nil
		},
	); err != nil {
		return 0, fmt.Errorf("gateway: replay %s commands: %w", market, err)
	}
	logicalLast, err := journal.LastIndex()
	if err != nil {
		return 0, err
	}
	if logicalLast > lastApplied {
		lastApplied = logicalLast
	}
	return lastApplied, nil
}

func runMarketDataConsumer(
	ctx context.Context,
	market Market,
	queue *eventstream.Queue[engine.Event],
	aggregator *marketdata.Aggregator,
) {
	for {
		event, ok := queue.Next(ctx)
		if !ok {
			return
		}
		if _, err := aggregator.Apply(event); err != nil {
			logrus.WithError(err).WithField("market", market).Error("apply market-data event")
		}
	}
}

func runPrivateDataConsumer(
	ctx context.Context,
	queue *eventstream.Queue[engine.Event],
	projector *privatedata.Projector,
) {
	for {
		event, ok := queue.Next(ctx)
		if !ok {
			return
		}
		if projector == nil {
			continue
		}
		projector.Apply(event)
	}
}

func runOutboxConsumer(
	ctx context.Context,
	market Market,
	queue *eventstream.Queue[engine.Event],
	marketOutbox *outbox.Outbox,
) {
	for {
		event, ok := queue.Next(ctx)
		if !ok {
			return
		}
		batch := []engine.Event{event}
		for len(batch) < 64 {
			next, ok := queue.TryNext()
			if !ok {
				break
			}
			batch = append(batch, next)
		}
		for {
			if _, err := marketOutbox.AppendBatch(batch); err == nil {
				break
			} else {
				logrus.WithError(err).WithField("market", market).Error("persist matching events")
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
}

func observeOutboxTradeIDs(orderIDs *engine.OrderIDSequencer, source *outbox.Outbox) error {
	var after uint64
	for {
		records, err := source.ReadAfter(after, 1_024)
		if err != nil {
			return err
		}
		if len(records) == 0 {
			return nil
		}
		for _, record := range records {
			if record.Event.Kind != engine.EventKindTrade || record.Event.Trade.TradeID == 0 {
				continue
			}
			if err := orderIDs.Observe(engine.OrderID(record.Event.Trade.TradeID)); err != nil {
				return fmt.Errorf("outbox index %d: %w", record.Index, err)
			}
		}
		after = records[len(records)-1].Index
	}
}

func runSnapshotManager(ctx context.Context, manager *snapshotstore.Manager) {
	for {
		err := manager.Run(ctx)
		if errors.Is(err, context.Canceled) {
			return
		}
		logrus.WithError(err).WithField("market", manager.Market).Error("snapshot capture failed")
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

func (r *exchangeRuntime) close() error {
	if r == nil {
		return nil
	}
	var result error
	if r.ingest != nil {
		if err := r.ingest.Close(); err != nil {
			result = err
		}
	}
	if r.cancel != nil {
		r.cancel()
	}
	r.wg.Wait()
	if r.sequencer != nil {
		if err := r.sequencer.Close(); err != nil && result == nil {
			result = err
		}
	} else if r.journal != nil {
		if err := r.journal.Close(); err != nil && result == nil {
			result = err
		}
	}
	for _, marketOutbox := range r.outboxes {
		if err := marketOutbox.Close(); err != nil && result == nil {
			result = err
		}
	}
	for _, store := range r.snapshots {
		if err := store.Close(); err != nil && result == nil {
			result = err
		}
	}
	return result
}

func bookMapByName(books map[Market]*engine.Orderbook) map[string]*engine.Orderbook {
	result := make(map[string]*engine.Orderbook, len(books))
	for market, book := range books {
		result[string(market)] = book
	}
	return result
}

func rebuildOrderIndexes(books map[Market]*engine.Orderbook) (map[int64][]UserOrder, map[engine.OrderID]Market) {
	orders := make(map[int64][]UserOrder)
	orderMarkets := make(map[engine.OrderID]Market)
	for market, book := range books {
		for _, level := range append(book.Asks(), book.Bids()...) {
			for _, order := range level.Orders {
				orders[order.UserID] = append(orders[order.UserID], UserOrder{
					Market: market,
					ID:     order.ID,
				})
				orderMarkets[order.ID] = market
			}
		}
	}
	return orders, orderMarkets
}

func exchangeDataDir() string {
	if value := os.Getenv("EXCHANGE_DATA_DIR"); value != "" {
		return value
	}
	return "data"
}

func ingestSocketPath(dataDir string) (string, bool, error) {
	value := os.Getenv("EXCHANGE_INGEST_SOCKET")
	switch value {
	case "off", "disabled":
		return "", false, nil
	case "":
		return filepath.Join(dataDir, "ingest.sock"), true, nil
	default:
		return value, true, nil
	}
}

func snapshotInterval() (time.Duration, error) {
	value := os.Getenv("EXCHANGE_SNAPSHOT_INTERVAL")
	if value == "" {
		return defaultSnapshotPeriod, nil
	}
	interval, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("gateway: parse EXCHANGE_SNAPSHOT_INTERVAL: %w", err)
	}
	if interval <= 0 {
		return 0, fmt.Errorf("gateway: EXCHANGE_SNAPSHOT_INTERVAL must be positive")
	}
	return interval, nil
}

func exchangeWALOptions() (wal.Options, error) {
	value := os.Getenv("EXCHANGE_WAL_SEGMENT_BYTES")
	if value == "" {
		return wal.Options{}, nil
	}
	size, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return wal.Options{}, fmt.Errorf("gateway: parse EXCHANGE_WAL_SEGMENT_BYTES: %w", err)
	}
	if size <= 0 {
		return wal.Options{}, fmt.Errorf("gateway: EXCHANGE_WAL_SEGMENT_BYTES must be positive")
	}
	return wal.Options{MaxSegmentBytes: size}, nil
}

func exchangeOrderPoolCapacity() (int, error) {
	value := os.Getenv("EXCHANGE_ORDER_POOL_CAPACITY")
	if value == "" {
		return defaultOrderPoolCapacity, nil
	}
	capacity, err := strconv.Atoi(value)
	if err != nil {
		return 0, fmt.Errorf("gateway: parse EXCHANGE_ORDER_POOL_CAPACITY: %w", err)
	}
	if capacity <= 0 {
		return 0, fmt.Errorf("gateway: EXCHANGE_ORDER_POOL_CAPACITY must be positive")
	}
	return capacity, nil
}

func marketDir(market Market) string {
	return strings.ReplaceAll(strings.ToLower(string(market)), "/", "_")
}

func sequencerHTTPStatus(err error) int {
	switch {
	case errors.Is(err, sequencer.ErrOverloaded):
		return http.StatusTooManyRequests
	case errors.Is(err, engine.ErrOrderPoolExhausted):
		return http.StatusTooManyRequests
	case errors.Is(err, sequencer.ErrClosed), errors.Is(err, sequencer.ErrUnavailable):
		return http.StatusServiceUnavailable
	case errors.Is(err, context.DeadlineExceeded):
		return http.StatusGatewayTimeout
	default:
		return http.StatusBadRequest
	}
}

// Append implements the UDS command ingress contract.
func (ex *Exchange) Append(ctx context.Context, payload []byte) (uint64, error) {
	cmd, err := command.Decode(payload)
	if err != nil {
		return 0, err
	}
	if ex.runtime == nil || ex.runtime.sequencer == nil {
		return 0, fmt.Errorf("gateway: matching sequencer unavailable")
	}
	if cmd.Kind == command.KindMove {
		return 0, fmt.Errorf("gateway: move ingress requires balance amendment support")
	}

	if cmd.Kind == command.KindCancel {
		return ex.appendCancel(ctx, cmd)
	}
	book, ok := ex.orderbooks[Market(cmd.Market)]
	if !ok {
		return 0, fmt.Errorf("gateway: market not found")
	}
	orderType := LimitOrder
	if cmd.Kind == command.KindPlaceMarket {
		orderType = MarketOrder
	}
	reservationID, err := ex.reserveOrderFunds(
		ctx,
		Market(cmd.Market),
		orderType,
		cmd.Price,
		cmd.OrderSpec(),
		book,
	)
	if err != nil {
		return 0, err
	}
	result, err := ex.runtime.sequencer.Submit(ctx, cmd)
	if err != nil {
		ex.releaseReservationAfterFailure(ctx, reservationID)
		return result.Index, err
	}
	if cmd.Kind == command.KindPlaceLimit {
		if _, open := book.OpenOrder(cmd.OrderID); open {
			ex.mu.Lock()
			ex.Orders[cmd.UserID] = append(ex.Orders[cmd.UserID], UserOrder{
				Market: Market(cmd.Market),
				ID:     cmd.OrderID,
			})
			ex.orderMarkets[cmd.OrderID] = Market(cmd.Market)
			ex.mu.Unlock()
		}
	}
	if err := ex.handleMatches(ctx, Market(cmd.Market), result.Trades); err != nil {
		return result.Index, err
	}
	if cmd.Kind == command.KindPlaceMarket {
		if _, err := ex.releaseOrderReservation(ctx, reservationID); err != nil &&
			!errors.Is(err, account.ErrReservationNotFound) {
			return result.Index, err
		}
	}
	return result.Index, nil
}

func (ex *Exchange) appendCancel(ctx context.Context, cmd command.Command) (uint64, error) {
	market, ownerID, ok := ex.orderMarket(cmd.OrderID)
	if !ok {
		return 0, fmt.Errorf("gateway: order not found")
	}
	if cmd.UserID != 0 && cmd.UserID != ownerID {
		return 0, fmt.Errorf("gateway: order does not belong to user")
	}
	cmd.Market = string(market)
	cmd.UserID = ownerID
	result, err := ex.runtime.sequencer.Submit(ctx, cmd)
	if err != nil {
		return result.Index, err
	}
	if _, err := ex.releaseOrderReservation(ctx, orderReservationID(cmd.OrderID)); err != nil &&
		!errors.Is(err, account.ErrReservationNotFound) {
		return result.Index, err
	}
	ex.mu.Lock()
	delete(ex.orderMarkets, cmd.OrderID)
	orders := ex.Orders[ownerID]
	filtered := orders[:0]
	for _, order := range orders {
		if order.ID != cmd.OrderID {
			filtered = append(filtered, order)
		}
	}
	ex.Orders[ownerID] = filtered
	ex.mu.Unlock()
	return result.Index, nil
}
