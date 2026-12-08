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
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/marketmodel"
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
	journal        *command.Journal
	sequencer      *sequencer.Sequencer
	ingest         *ingest.Server
	outboxes       map[Market]*outbox.Outbox
	snapshots      map[Market]*snapshotstore.Store
	dispatchers    []*kafka.Dispatcher
	marketData     *marketdata.Aggregator
	shadow         *snapshotstore.ShadowSnapshotter
	shadowPath     string
	shadowCh       chan struct{}
	shadowExternal bool
	settledTrades  *tradeSettlementCache
	asyncClearing  bool

	cancel context.CancelFunc
	wg     sync.WaitGroup
}

type tradeSettlementCache struct {
	mu    sync.RWMutex
	refs  map[string]struct{}
	order []string
	next  int
}

func newTradeSettlementCache(capacity int) *tradeSettlementCache {
	if capacity <= 0 {
		capacity = 65_536
	}
	return &tradeSettlementCache{
		refs:  make(map[string]struct{}, capacity),
		order: make([]string, 0, capacity),
	}
}

func (c *tradeSettlementCache) mark(reference string) {
	if c == nil || reference == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, exists := c.refs[reference]; exists {
		return
	}
	if len(c.order) < cap(c.order) {
		c.order = append(c.order, reference)
		c.refs[reference] = struct{}{}
		return
	}
	old := c.order[c.next]
	delete(c.refs, old)
	c.order[c.next] = reference
	c.next = (c.next + 1) % len(c.order)
	c.refs[reference] = struct{}{}
}

func (c *tradeSettlementCache) contains(reference string) bool {
	if c == nil || reference == "" {
		return false
	}
	c.mu.RLock()
	_, ok := c.refs[reference]
	c.mu.RUnlock()
	return ok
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
	if envBoolOrDefault("EXCHANGE_LIGHTWEIGHT_MARKETS", false) {
		return openLightweightExchangeRuntime(orderIDs, privateData)
	}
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
		journal:       journal,
		outboxes:      make(map[Market]*outbox.Outbox),
		snapshots:     make(map[Market]*snapshotstore.Store),
		marketData:    marketdata.NewAggregator(marketdata.Options{}),
		settledTrades: newTradeSettlementCache(65_536),
		asyncClearing: envBoolOrDefault("EXCHANGE_ASYNC_ACCOUNT_CLEARING", false),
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
	markets, err := exchangeMarkets()
	if err != nil {
		return nil, nil, err
	}
	for _, market := range markets {
		book := engine.NewOrderbookWithOptions(engine.OrderbookOptions{
			KeepTrades:        envBoolOrDefault("EXCHANGE_KEEP_TRADES", true),
			OrderPoolCapacity: orderPoolCapacity,
		})
		if err := book.SetMarketRules(defaultMarketRules()); err != nil {
			return nil, nil, err
		}
		store, err := snapshotstore.NewStore(filepath.Join(dataDir, "snapshots", marketDir(market)))
		if err != nil {
			return nil, nil, err
		}
		runtime.snapshots[market] = store
		books[market] = book
		stores[market] = store
	}

	shadowEnabled, shadowPath, err := shadowSnapshotConfig(dataDir)
	if err != nil {
		return nil, nil, err
	}
	recoveredFromBundle := false
	shadowExternal := shadowSnapshotExternalEnabled()
	if shadowEnabled && shadowExternal {
		runtime.shadowExternal = true
	}
	if shadowEnabled {
		runtime.shadowPath = shadowPath
		if _, err := os.Stat(shadowPath); err == nil {
			restoredIndexes, err := restoreBundleIntoBooks(ctx, journal, shadowPath, books, orderIDs)
			if err != nil {
				return nil, nil, fmt.Errorf("gateway: restore shadow bundle: %w", err)
			}
			initialIndexes = restoredIndexes
			recoveredFromBundle = true
		} else if !errors.Is(err, os.ErrNotExist) {
			return nil, nil, fmt.Errorf("gateway: inspect shadow bundle: %w", err)
		}
	}
	if !recoveredFromBundle {
		for _, market := range markets {
			lastApplied, err := recoverMarket(
				journal,
				stores[market],
				string(market),
				books[market],
				orderIDs,
			)
			if err != nil {
				return nil, nil, err
			}
			initialIndexes[string(market)] = lastApplied
		}
	}
	if shadowEnabled && !shadowExternal {
		lastIndex, err := journal.LastIndex()
		if err != nil {
			return nil, nil, err
		}
		shadowBooks := make(map[string]*engine.Orderbook, len(markets))
		for _, market := range markets {
			shadowBook := engine.NewOrderbookWithOptions(engine.OrderbookOptions{
				KeepTrades:   false,
				SingleWriter: true,
			})
			if err := shadowBook.SetMarketRules(books[market].MarketRules()); err != nil {
				return nil, nil, fmt.Errorf("gateway: configure shadow %s: %w", market, err)
			}
			if err := shadowBook.RestoreValidated(books[market].Snapshot()); err != nil {
				return nil, nil, fmt.Errorf("gateway: seed shadow %s: %w", market, err)
			}
			shadowBooks[string(market)] = shadowBook
		}
		startIndex := lastIndex + 1
		if startIndex == 0 {
			startIndex = 1
		}
		shadow, err := snapshotstore.NewShadowSnapshotter(snapshotstore.ShadowOptions{
			WALDir:            filepath.Join(dataDir, "wal", "commands"),
			Books:             shadowBooks,
			StartIndex:        startIndex,
			InitialMaxOrderID: orderIDs.HighWatermark(),
			DurableIndex:      journal.DurableIndex,
			BaseIndex:         journal.BaseIndex,
			StreamOptions: snapshotstore.StreamOptions{
				BufferSize: 256 << 10,
				ChunkSize:  256 << 10,
				Validated:  true,
			},
			OnApplyError: func(index uint64, cmd command.Command, applyErr error) error {
				logrus.WithError(applyErr).WithFields(logrus.Fields{
					"market":   cmd.Market,
					"walIndex": index,
					"orderID":  cmd.OrderID,
				}).Warn("shadow deterministic command rejection")
				return nil
			},
			OnPublished: func(index uint64, _ string) error {
				if err := journal.TruncateBefore(index + 1); err != nil {
					return fmt.Errorf("gateway: truncate WAL after shadow snapshot %d: %w", index, err)
				}
				return nil
			},
		})
		if err != nil {
			return nil, nil, err
		}
		runtime.shadow = shadow
		runtime.shadowCh = make(chan struct{}, 1)
	}

	for _, market := range markets {
		book := books[market]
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
		clearingOptions := clearing.Options{
			AlreadySettled: runtime.settledTrades.contains,
			OnTradeSettled: runtime.settledTrades.mark,
		}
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
	}

	sequencerOptions := sequencer.Options{InitialIndexes: initialIndexes}
	if value := strings.TrimSpace(os.Getenv("EXCHANGE_SEQUENCER_REQUEST_QUEUE_DEPTH")); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil || parsed <= 0 {
			return nil, nil, fmt.Errorf("gateway: invalid EXCHANGE_SEQUENCER_REQUEST_QUEUE_DEPTH")
		}
		sequencerOptions.RequestQueueDepth = parsed
	}
	if value := strings.TrimSpace(os.Getenv("EXCHANGE_SEQUENCER_MAX_IN_FLIGHT")); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil || parsed <= 0 {
			return nil, nil, fmt.Errorf("gateway: invalid EXCHANGE_SEQUENCER_MAX_IN_FLIGHT")
		}
		sequencerOptions.MaxInFlight = parsed
	}
	if value := strings.TrimSpace(os.Getenv("EXCHANGE_SEQUENCER_APPLY_QUEUE_DEPTH")); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil || parsed <= 0 {
			return nil, nil, fmt.Errorf("gateway: invalid EXCHANGE_SEQUENCER_APPLY_QUEUE_DEPTH")
		}
		sequencerOptions.ApplyQueueDepth = parsed
	}
	sequencerOptions.SkipIdleMarketAdvance = envBoolOrDefault(
		"EXCHANGE_SEQUENCER_SKIP_IDLE_ADVANCE",
		false,
	)
	marketSequencer, err := sequencer.New(
		journal,
		bookMapByName(books),
		sequencerOptions,
	)
	if err != nil {
		return nil, nil, err
	}
	runtime.sequencer = marketSequencer

	interval, err := snapshotInterval()
	if err != nil {
		return nil, nil, err
	}
	if runtime.shadow != nil {
		runtime.wg.Add(2)
		go func() {
			defer runtime.wg.Done()
			runShadowTrigger(ctx, interval, runtime.shadowCh)
		}()
		go func() {
			defer runtime.wg.Done()
			if err := runtime.shadow.Run(ctx, runtime.shadowPath, runtime.shadowCh); err != nil &&
				!errors.Is(err, context.Canceled) {
				logrus.WithError(err).Error("shadow snapshotter stopped")
			}
		}()
	} else if runtime.shadowExternal {
		runtime.wg.Add(1)
		go func() {
			defer runtime.wg.Done()
			runShadowManifestTruncator(ctx, journal, runtime.shadowPath)
		}()
	} else {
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

// openLightweightExchangeRuntime is the all-symbol mode for a single process.
// It keeps the command WAL, matching engine, account clearing, and live
// market-data aggregator, but avoids per-market snapshot and outbox workers.
// Production all-symbol deployments should shard symbols across processes.
func openLightweightExchangeRuntime(
	orderIDs *engine.OrderIDSequencer,
	privateData *privatedata.Hub,
) (map[Market]*engine.Orderbook, *exchangeRuntime, error) {
	dataDir := exchangeDataDir()
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return nil, nil, fmt.Errorf("gateway: create lightweight data directory: %w", err)
	}
	walOptions, err := exchangeWALOptions()
	if err != nil {
		return nil, nil, err
	}
	journal, err := command.Open(filepath.Join(dataDir, "wal", "commands"), walOptions)
	if err != nil {
		return nil, nil, err
	}
	runtime := &exchangeRuntime{
		journal:       journal,
		outboxes:      make(map[Market]*outbox.Outbox),
		snapshots:     make(map[Market]*snapshotstore.Store),
		marketData:    marketdata.NewAggregator(marketdata.Options{}),
		settledTrades: newTradeSettlementCache(65_536),
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = runtime.close()
		}
	}()
	ctx, cancel := context.WithCancel(context.Background())
	runtime.cancel = cancel

	markets, err := exchangeMarkets()
	if err != nil {
		return nil, nil, err
	}
	orderPoolCapacity, err := exchangeOrderPoolCapacity()
	if err != nil {
		return nil, nil, err
	}
	eventCapacity, err := lightweightEventQueueCapacity()
	if err != nil {
		return nil, nil, err
	}
	books := make(map[Market]*engine.Orderbook, len(markets))
	for _, market := range markets {
		book := engine.NewOrderbookWithOptions(engine.OrderbookOptions{
			KeepTrades:        envBoolOrDefault("EXCHANGE_KEEP_TRADES", false),
			OrderPoolCapacity: orderPoolCapacity,
		})
		if err := book.SetMarketRules(defaultMarketRules()); err != nil {
			return nil, nil, err
		}
		books[market] = book
	}

	baseIndex, err := journal.BaseIndex()
	if err != nil {
		return nil, nil, err
	}
	if baseIndex > 1 {
		return nil, nil, fmt.Errorf(
			"gateway: lightweight mode requires WAL base 1, got %d",
			baseIndex,
		)
	}
	if err := journal.ReplayFrom(1, func(_ uint64, cmd command.Command) error {
		return orderIDs.Observe(cmd.OrderID)
	}); err != nil {
		return nil, nil, fmt.Errorf("gateway: observe lightweight order IDs: %w", err)
	}
	for _, market := range markets {
		if err := journal.ReplayMarketFrom(
			baseIndex,
			string(market),
			books[market],
			nil,
		); err != nil {
			return nil, nil, fmt.Errorf("gateway: replay lightweight %s: %w", market, err)
		}
	}
	lastIndex, err := journal.LastIndex()
	if err != nil {
		return nil, nil, err
	}
	initialIndexes := make(map[string]uint64, len(markets))
	for _, market := range markets {
		initialIndexes[string(market)] = lastIndex
	}

	var privateProjector *privatedata.Projector
	if privateData != nil {
		privateProjector = privatedata.NewProjector(privateData)
	}
	for _, market := range markets {
		queue := engine.NewEventQueue(eventCapacity)
		if err := books[market].SetEventQueue(string(market), queue); err != nil {
			return nil, nil, err
		}
		if err := runtime.marketData.Seed(string(market), books[market]); err != nil {
			return nil, nil, err
		}
		runtime.wg.Add(1)
		go func(market Market, queue *engine.EventQueue) {
			defer runtime.wg.Done()
			for {
				event, ok := queue.Next(ctx)
				if !ok {
					return
				}
				if _, err := runtime.marketData.Apply(event); err != nil {
					logrus.WithError(err).WithField("market", market).Error("apply lightweight market data")
				}
				if privateProjector != nil {
					privateProjector.Apply(event)
				}
			}
		}(market, queue)
	}

	sequencerOptions := sequencer.Options{InitialIndexes: initialIndexes}
	if value := strings.TrimSpace(os.Getenv("EXCHANGE_SEQUENCER_REQUEST_QUEUE_DEPTH")); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil || parsed <= 0 {
			return nil, nil, fmt.Errorf("gateway: invalid EXCHANGE_SEQUENCER_REQUEST_QUEUE_DEPTH")
		}
		sequencerOptions.RequestQueueDepth = parsed
	}
	if value := strings.TrimSpace(os.Getenv("EXCHANGE_SEQUENCER_MAX_IN_FLIGHT")); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil || parsed <= 0 {
			return nil, nil, fmt.Errorf("gateway: invalid EXCHANGE_SEQUENCER_MAX_IN_FLIGHT")
		}
		sequencerOptions.MaxInFlight = parsed
	}
	if value := strings.TrimSpace(os.Getenv("EXCHANGE_SEQUENCER_APPLY_QUEUE_DEPTH")); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil || parsed <= 0 {
			return nil, nil, fmt.Errorf("gateway: invalid EXCHANGE_SEQUENCER_APPLY_QUEUE_DEPTH")
		}
		sequencerOptions.ApplyQueueDepth = parsed
	}
	sequencerOptions.SkipIdleMarketAdvance = envBoolOrDefault(
		"EXCHANGE_SEQUENCER_SKIP_IDLE_ADVANCE",
		true,
	)
	marketSequencer, err := sequencer.New(
		journal,
		bookMapByName(books),
		sequencerOptions,
	)
	if err != nil {
		return nil, nil, err
	}
	runtime.sequencer = marketSequencer
	if envBoolOrDefault("EXCHANGE_ASYNC_ACCOUNT_CLEARING", false) {
		logrus.Warn("lightweight market mode disables asynchronous clearing")
		runtime.asyncClearing = false
	}
	cleanup = false
	logrus.WithFields(logrus.Fields{
		"markets":          len(markets),
		"event_queue_size": eventCapacity,
	}).Info("lightweight all-symbol market runtime enabled")
	return books, runtime, nil
}

func lightweightEventQueueCapacity() (int, error) {
	value := strings.TrimSpace(os.Getenv("EXCHANGE_LIGHTWEIGHT_EVENT_QUEUE"))
	if value == "" {
		return 64, nil
	}
	parsed, err := strconv.Atoi(value)
	if err != nil || parsed <= 0 {
		return 0, fmt.Errorf("gateway: invalid EXCHANGE_LIGHTWEIGHT_EVENT_QUEUE")
	}
	return parsed, nil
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
		header, err := store.LoadHeader()
		if errors.Is(err, snapshotstore.ErrNoSnapshot) {
			return nil
		}
		if err != nil {
			return err
		}
		if header.WALIndex < minimum {
			minimum = header.WALIndex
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
	header, err := store.LoadHeader()
	switch {
	case err == nil:
		if header.Market != market {
			return 0, fmt.Errorf("gateway: snapshot market %q, want %q", header.Market, market)
		}
		if _, _, err := store.RestoreStream(
			context.Background(),
			market,
			book,
			snapshotstore.StreamOptions{
				Validated: true,
				OnOrder: func(order engine.OrderSnapshot) error {
					return orderIDs.Observe(order.ID)
				},
			},
		); err != nil {
			return 0, fmt.Errorf("gateway: restore %s snapshot: %w", market, err)
		}
		lastApplied = header.WALIndex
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
	return replayMarketAfter(journal, market, book, lastApplied)
}

func replayMarketAfter(
	journal *command.Journal,
	market string,
	book *engine.Orderbook,
	lastApplied uint64,
) (uint64, error) {
	baseIndex, err := journal.BaseIndex()
	if err != nil {
		return 0, err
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

func runShadowTrigger(ctx context.Context, interval time.Duration, trigger chan<- struct{}) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			select {
			case trigger <- struct{}{}:
			default:
			}
		}
	}
}

func runShadowManifestTruncator(
	ctx context.Context,
	journal *command.Journal,
	bundlePath string,
) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	var last uint64
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			manifest, err := snapshotstore.ReadManifest(snapshotstore.ManifestPath(bundlePath))
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil {
				logrus.WithError(err).Error("read external shadow manifest")
				continue
			}
			if manifest.WALIndex == 0 || manifest.WALIndex <= last {
				continue
			}
			if manifest.WALIndex == ^uint64(0) {
				logrus.Error("external shadow WAL index exhausted")
				continue
			}
			if err := journal.TruncateBefore(manifest.WALIndex + 1); err != nil {
				logrus.WithError(err).WithField("walIndex", manifest.WALIndex).
					Error("truncate WAL after external shadow snapshot")
				continue
			}
			last = manifest.WALIndex
		}
	}
}

func restoreBundleIntoBooks(
	ctx context.Context,
	journal *command.Journal,
	path string,
	books map[Market]*engine.Orderbook,
	orderIDs *engine.OrderIDSequencer,
) (map[string]uint64, error) {
	manifest, err := snapshotstore.ReadManifest(snapshotstore.ManifestPath(path))
	if err != nil {
		return nil, err
	}
	if int(manifest.Entries) != len(books) {
		return nil, fmt.Errorf(
			"gateway: shadow bundle entries=%d markets=%d",
			manifest.Entries,
			len(books),
		)
	}
	if manifest.MaxOrderID != 0 {
		if err := orderIDs.Observe(engine.OrderID(manifest.MaxOrderID)); err != nil {
			return nil, fmt.Errorf("gateway: observe shadow order ID watermark: %w", err)
		}
	}

	seen := make(map[Market]struct{}, len(books))
	headers, _, err := snapshotstore.ReadBundleStream(
		ctx,
		path,
		len(books),
		func(header snapshotstore.Header) (*engine.Orderbook, error) {
			market := Market(header.Market)
			book := books[market]
			if book == nil {
				return nil, fmt.Errorf("gateway: shadow bundle market %q has no orderbook", header.Market)
			}
			if _, exists := seen[market]; exists {
				return nil, fmt.Errorf("gateway: duplicate shadow bundle market %q", header.Market)
			}
			seen[market] = struct{}{}
			return book, nil
		},
		snapshotstore.StreamOptions{
			Validated: true,
			OnOrder: func(order engine.OrderSnapshot) error {
				return orderIDs.Observe(order.ID)
			},
		},
	)
	if err != nil {
		return nil, err
	}
	if len(seen) != len(books) {
		return nil, fmt.Errorf("gateway: restored shadow markets=%d expected=%d", len(seen), len(books))
	}
	for _, header := range headers {
		if header.WALIndex != manifest.WALIndex {
			return nil, fmt.Errorf(
				"gateway: shadow market %s WAL index=%d want=%d",
				header.Market,
				header.WALIndex,
				manifest.WALIndex,
			)
		}
	}

	indexes := make(map[string]uint64, len(books))
	for market, book := range books {
		lastApplied, err := replayMarketAfter(journal, string(market), book, manifest.WALIndex)
		if err != nil {
			return nil, err
		}
		indexes[string(market)] = lastApplied
	}
	return indexes, nil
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

func rebuildOrderIndexes(
	books map[Market]*engine.Orderbook,
) (
	map[int64]map[engine.OrderID]Market,
	map[engine.OrderID]Market,
	map[engine.OrderID]int64,
) {
	orders := make(map[int64]map[engine.OrderID]Market)
	orderMarkets := make(map[engine.OrderID]Market)
	orderOwners := make(map[engine.OrderID]int64)
	for market, book := range books {
		for _, level := range append(book.Asks(), book.Bids()...) {
			for _, order := range level.Orders {
				if orders[order.UserID] == nil {
					orders[order.UserID] = make(map[engine.OrderID]Market)
				}
				orders[order.UserID][order.ID] = market
				orderMarkets[order.ID] = market
				orderOwners[order.ID] = order.UserID
			}
		}
	}
	return orders, orderMarkets, orderOwners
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

func shadowSnapshotConfig(dataDir string) (bool, string, error) {
	value := strings.TrimSpace(os.Getenv("EXCHANGE_SHADOW_SNAPSHOT"))
	if value == "" {
		return false, "", nil
	}
	enabled, err := strconv.ParseBool(value)
	if err != nil {
		return false, "", fmt.Errorf("gateway: parse EXCHANGE_SHADOW_SNAPSHOT: %w", err)
	}
	path := strings.TrimSpace(os.Getenv("EXCHANGE_SHADOW_SNAPSHOT_PATH"))
	if path == "" {
		path = filepath.Join(dataDir, "snapshots", "exchange.bundle")
	}
	return enabled, path, nil
}

func shadowSnapshotExternalEnabled() bool {
	value := strings.TrimSpace(os.Getenv("EXCHANGE_SHADOW_SNAPSHOT_EXTERNAL"))
	if value == "" {
		return false
	}
	enabled, err := strconv.ParseBool(value)
	return err == nil && enabled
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
	if capacity < 0 {
		return 0, fmt.Errorf("gateway: EXCHANGE_ORDER_POOL_CAPACITY must not be negative")
	}
	return capacity, nil
}

func exchangeMarkets() ([]Market, error) {
	value := strings.TrimSpace(os.Getenv("EXCHANGE_MARKETS"))
	if value == "" {
		if path := strings.TrimSpace(os.Getenv("EXCHANGE_MARKETS_FILE")); path != "" {
			contents, err := os.ReadFile(path)
			if err != nil {
				return nil, fmt.Errorf("gateway: read EXCHANGE_MARKETS_FILE: %w", err)
			}
			lines := strings.Split(string(contents), "\n")
			filtered := make([]string, 0, len(lines))
			for _, line := range lines {
				line = strings.TrimSpace(line)
				if line == "" || strings.HasPrefix(line, "#") {
					continue
				}
				filtered = append(filtered, line)
			}
			value = strings.Join(filtered, ",")
		}
	}
	if value == "" {
		return []Market{MarketETH, MarketBTC}, nil
	}
	parts := strings.Split(value, ",")
	markets := make([]Market, 0, len(parts))
	seen := make(map[string]struct{}, len(parts))
	for _, part := range parts {
		name := strings.ToUpper(strings.TrimSpace(part))
		if name == "" {
			continue
		}
		if _, err := marketmodel.ParseName(name); err != nil {
			return nil, fmt.Errorf("gateway: invalid EXCHANGE_MARKETS entry %q: %w", part, err)
		}
		if _, ok := seen[name]; ok {
			continue
		}
		seen[name] = struct{}{}
		markets = append(markets, Market(name))
	}
	if len(markets) == 0 {
		return nil, fmt.Errorf("gateway: EXCHANGE_MARKETS must contain at least one market")
	}
	return markets, nil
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
			if ex.Orders[cmd.UserID] == nil {
				ex.Orders[cmd.UserID] = make(map[engine.OrderID]Market)
			}
			ex.Orders[cmd.UserID][cmd.OrderID] = Market(cmd.Market)
			ex.orderMarkets[cmd.OrderID] = Market(cmd.Market)
			ex.orderOwners[cmd.OrderID] = cmd.UserID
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
	delete(ex.orderOwners, cmd.OrderID)
	if orders := ex.Orders[ownerID]; orders != nil {
		delete(orders, cmd.OrderID)
		if len(orders) == 0 {
			delete(ex.Orders, ownerID)
		}
	}
	ex.mu.Unlock()
	return result.Index, nil
}
