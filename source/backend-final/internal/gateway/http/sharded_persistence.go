package httpapi

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/eventrouter"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/eventstream"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/marketdata"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/messaging/kafka"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/command"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/outbox"
	shardconfig "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/sharded"
	snapshotstore "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/snapshot"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/privatedata"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/sequencer"
	"github.com/sirupsen/logrus"
)

const (
	shardIngressCapacity     = 8_192
	shardDownstreamCapacity  = 2_048
	shardOutboxQueueCapacity = 4_096
)

type shardRuntime struct {
	id        int
	scope     string
	markets   []Market
	books     []*engine.Orderbook
	gates     []*sync.Mutex
	sequences []snapshotstore.SequenceSource
	ingress   *eventstream.MPSCQueue[engine.Event]
	outbox    *outbox.Outbox
}

type shardedSnapshotter struct {
	journal      *command.Journal
	sequencer    *sequencer.Sequencer
	shards       []*shardRuntime
	dataDir      string
	interval     time.Duration
	orderIDs     *engine.OrderIDSequencer
	accounts     *account.Service
	lastTruncate atomic.Uint64
	lastDuration atomic.Uint64
	lastWALIndex atomic.Uint64
}

type tradeProjectionTracker struct {
	mu        sync.Mutex
	completed map[uint64]struct{}
	order     []uint64
	next      int
	waiters   map[uint64][]chan struct{}
}

func newTradeProjectionTracker(capacity int) *tradeProjectionTracker {
	if capacity <= 0 {
		capacity = 65_536
	}
	return &tradeProjectionTracker{
		completed: make(map[uint64]struct{}, capacity),
		order:     make([]uint64, 0, capacity),
		waiters:   make(map[uint64][]chan struct{}),
	}
}

func (t *tradeProjectionTracker) Mark(event engine.Event) {
	if t == nil || event.Kind != engine.EventKindTrade || event.Trade.TradeID == 0 {
		return
	}
	id := event.Trade.TradeID
	t.mu.Lock()
	defer t.mu.Unlock()
	if waiters := t.waiters[id]; len(waiters) > 0 {
		for _, waiter := range waiters {
			close(waiter)
		}
		delete(t.waiters, id)
		return
	}
	if _, exists := t.completed[id]; exists {
		return
	}
	if len(t.order) < cap(t.order) {
		t.order = append(t.order, id)
		t.completed[id] = struct{}{}
		return
	}
	delete(t.completed, t.order[t.next])
	t.order[t.next] = id
	t.next = (t.next + 1) % len(t.order)
	t.completed[id] = struct{}{}
}

func (t *tradeProjectionTracker) Wait(ctx context.Context, event engine.Event) error {
	if t == nil || event.Kind != engine.EventKindTrade || event.Trade.TradeID == 0 {
		return nil
	}
	id := event.Trade.TradeID
	t.mu.Lock()
	if _, ok := t.completed[id]; ok {
		t.mu.Unlock()
		return nil
	}
	waiter := make(chan struct{})
	t.waiters[id] = append(t.waiters[id], waiter)
	t.mu.Unlock()
	select {
	case <-waiter:
		return nil
	case <-ctx.Done():
		t.mu.Lock()
		waiters := t.waiters[id]
		for index, candidate := range waiters {
			if candidate == waiter {
				waiters = append(waiters[:index], waiters[index+1:]...)
				break
			}
		}
		if len(waiters) == 0 {
			delete(t.waiters, id)
		} else {
			t.waiters[id] = waiters
		}
		t.mu.Unlock()
		return ctx.Err()
	}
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
	if legacy := strings.TrimSpace(os.Getenv("EXCHANGE_LIGHTWEIGHT_MARKETS")); legacy != "" {
		logrus.WithField("value", legacy).Warn(
			"EXCHANGE_LIGHTWEIGHT_MARKETS is retired; sharded full persistence is always enabled",
		)
	}

	walOptions, err := exchangeWALOptions()
	if err != nil {
		return nil, nil, err
	}
	orderPoolCapacity, err := exchangeOrderPoolCapacity()
	if err != nil {
		return nil, nil, err
	}
	markets, err := exchangeMarkets()
	if err != nil {
		return nil, nil, err
	}
	marketNames := make([]string, len(markets))
	for i, market := range markets {
		marketNames[i] = string(market)
	}
	routes, err := shardconfig.Open(dataDir, marketNames)
	if err != nil {
		return nil, nil, err
	}

	journal, err := command.Open(filepath.Join(dataDir, "wal", "commands"), walOptions)
	if err != nil {
		return nil, nil, err
	}
	runtime := &exchangeRuntime{
		journal:    journal,
		outboxes:   make(map[string]*outbox.Outbox, routes.Count),
		snapshots:  make(map[Market]*snapshotstore.Store),
		marketData: marketdata.NewAggregator(marketdata.Options{}),
	}
	if privateData != nil {
		runtime.tradeProjection = newTradeProjectionTracker(65_536)
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = runtime.close()
		}
	}()

	ctx, cancel := context.WithCancel(context.Background())
	runtime.cancel = cancel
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
	var publishBalance func(account.BalanceSnapshot)
	var waitTradeProjection func(context.Context, engine.Event) error
	if privateData != nil {
		publishBalance = privateData.PublishBalance
	}
	if runtime.tradeProjection != nil {
		waitTradeProjection = runtime.tradeProjection.Wait
	}
	unifiedApplier, err := newUnifiedAccountApplier(
		accounts,
		books,
		publishBalance,
		waitTradeProjection,
	)
	if err != nil {
		return nil, nil, err
	}

	shadowEnabled, _, err := shadowSnapshotConfig(dataDir)
	if err != nil {
		return nil, nil, err
	}
	if shadowEnabled {
		return nil, nil, errors.New(
			"gateway: shadow snapshots are retired under unified account WAL",
		)
	}
	initialIndexes, err := recoverShardedBooks(
		ctx,
		journal,
		routes,
		markets,
		books,
		orderIDs,
		unifiedApplier,
	)
	if err != nil {
		return nil, nil, err
	}
	manager, ok := accounts.UnifiedTransactions()
	if !ok {
		return nil, nil, errors.New(
			"gateway: unified command WAL requires an account state store",
		)
	}
	if err := manager.SealBootstrap(); err != nil {
		return nil, nil, fmt.Errorf("gateway: seal account bootstrap: %w", err)
	}
	if err := accounts.CaptureSnapshot(ctx); err != nil {
		return nil, nil, fmt.Errorf(
			"gateway: checkpoint unified account recovery: %w",
			err,
		)
	}

	options, err := sequencerOptionsFromEnv(initialIndexes)
	if err != nil {
		return nil, nil, err
	}
	if options.ShardedApply {
		logrus.WithField("apply_shards", options.ApplyShards).
			Info("sharded unified apply enabled")
	}
	if options.ShardedApply && !unifiedApplier.EnablePipelinedTransactions() {
		logrus.Warn("sharded apply disabled: account store does not support pipelined transactions")
		options.ShardedApply = false
		options.SequentialApply = true
	}
	options.TransactionApplier = unifiedApplier
	marketSequencer, err := sequencer.New(journal, bookMapByName(books), options)
	if err != nil {
		return nil, nil, err
	}
	runtime.sequencer = marketSequencer
	if err := configureUnifiedAccountMutations(accounts, marketSequencer); err != nil {
		return nil, nil, err
	}

	for shardID := 0; shardID < routes.Count; shardID++ {
		if !shardHasMarkets(shardID, markets, routes) {
			continue
		}
		shard, err := startPersistenceShard(
			ctx,
			runtime,
			shardID,
			markets,
			books,
			routes,
			marketSequencer,
			orderIDs,
			tradePublisher,
			privateData,
			dataDir,
		)
		if err != nil {
			return nil, nil, err
		}
		runtime.shards = append(runtime.shards, shard)
	}

	interval, err := snapshotInterval()
	if err != nil {
		return nil, nil, err
	}
	runtime.shardedSnapshot = &shardedSnapshotter{
		journal:   journal,
		sequencer: marketSequencer,
		shards:    runtime.shards,
		dataDir:   dataDir,
		interval:  interval,
		orderIDs:  orderIDs,
		accounts:  accounts,
	}
	runtime.wg.Add(1)
	go func() {
		defer runtime.wg.Done()
		runtime.shardedSnapshot.Run(ctx)
	}()

	cleanup = false
	logrus.WithFields(logrus.Fields{
		"markets":            len(markets),
		"persistence_shards": routes.Count,
		"strategy":           routes.Meta.Strategy,
		"kafka_enabled":      tradePublisher != nil,
		"unified_account":    true,
	}).Info("sharded full persistence enabled")
	return books, runtime, nil
}

func startPersistenceShard(
	ctx context.Context,
	runtime *exchangeRuntime,
	id int,
	markets []Market,
	books map[Market]*engine.Orderbook,
	routes shardconfig.Routes,
	marketSequencer *sequencer.Sequencer,
	orderIDs *engine.OrderIDSequencer,
	publisher kafka.EventPublisher,
	privateData *privatedata.Hub,
	dataDir string,
) (*shardRuntime, error) {
	scope := shardconfig.Scope(id)
	shard := &shardRuntime{
		id:      id,
		scope:   scope,
		ingress: eventstream.NewMPSC[engine.Event](shardIngressCapacity),
	}
	for _, market := range markets {
		assigned, ok := routes.Shard(string(market))
		if !ok {
			return nil, fmt.Errorf("gateway: no shard route for %s", market)
		}
		if assigned != id {
			continue
		}
		book := books[market]
		if err := book.SetEventQueue(string(market), shard.ingress); err != nil {
			return nil, err
		}
		if err := runtime.marketData.Seed(string(market), book); err != nil {
			return nil, err
		}
		worker, ok := marketSequencer.Market(string(market))
		if !ok {
			return nil, fmt.Errorf("gateway: market %s missing from sequencer", market)
		}
		shard.markets = append(shard.markets, market)
		shard.books = append(shard.books, book)
		shard.gates = append(shard.gates, worker.Gate())
		shard.sequences = append(shard.sequences, worker)
	}
	if len(shard.markets) == 0 {
		return nil, fmt.Errorf("gateway: persistence shard %s has no markets", scope)
	}

	shardOutbox, err := outbox.Open(
		filepath.Join(dataDir, "outbox", scope),
		outbox.Options{},
	)
	if err != nil {
		return nil, err
	}
	shard.outbox = shardOutbox
	runtime.outboxes[scope] = shardOutbox
	if err := observeOutboxTradeIDs(orderIDs, shardOutbox); err != nil {
		_ = shardOutbox.Close()
		return nil, fmt.Errorf("gateway: observe %s outbox trade IDs: %w", scope, err)
	}

	marketDataQueue := eventstream.New[engine.Event](shardDownstreamCapacity)
	outboxQueue := eventstream.New[engine.Event](shardOutboxQueueCapacity)
	var privateDataQueue *eventstream.Queue[engine.Event]
	if privateData != nil {
		privateDataQueue = eventstream.New[engine.Event](shardDownstreamCapacity)
	}
	router, err := eventrouter.NewShard(
		scope,
		shard.ingress,
		marketDataQueue,
		outboxQueue,
		privateDataQueue,
		orderIDs,
		eventrouter.Options{
			OnError: func(err error) {
				logrus.WithError(err).WithField("shard", scope).Error("event router failed")
			},
		},
	)
	if err != nil {
		_ = shardOutbox.Close()
		return nil, err
	}

	runtime.wg.Add(3)
	go func() {
		defer runtime.wg.Done()
		router.Run(ctx)
	}()
	go func() {
		defer runtime.wg.Done()
		runMarketDataConsumer(ctx, Market(scope), marketDataQueue, runtime.marketData)
	}()
	go func() {
		defer runtime.wg.Done()
		runOutboxConsumer(
			ctx,
			scope,
			outboxQueue,
			shardOutbox,
		)
	}()

	var projector *privatedata.Projector
	if privateData != nil {
		projector = privatedata.NewProjector(privateData)
		runtime.wg.Add(1)
		go func() {
			defer runtime.wg.Done()
			runTrackedPrivateDataConsumer(
				ctx,
				privateDataQueue,
				projector,
				runtime.tradeProjection,
			)
		}()
	}

	if publisher != nil {
		dispatcher, err := kafka.NewDispatcher(
			scope,
			shardOutbox,
			publisher,
			kafka.DispatcherOptions{
				CursorName:       "kafka-trade-events-" + scope,
				AckSourceThrough: true,
			},
		)
		if err != nil {
			return nil, err
		}
		runtime.dispatchers = append(runtime.dispatchers, dispatcher)
		runtime.wg.Add(1)
		go func() {
			defer runtime.wg.Done()
			runTradeDispatcher(ctx, Market(scope), dispatcher)
		}()
	}
	return shard, nil
}

func shardHasMarkets(
	shardID int,
	markets []Market,
	routes shardconfig.Routes,
) bool {
	for _, market := range markets {
		assigned, ok := routes.Shard(string(market))
		if ok && assigned == shardID {
			return true
		}
	}
	return false
}

func recoverShardedBooks(
	ctx context.Context,
	journal *command.Journal,
	routes shardconfig.Routes,
	markets []Market,
	books map[Market]*engine.Orderbook,
	orderIDs *engine.OrderIDSequencer,
	unifiedApplier *unifiedAccountApplier,
) (map[string]uint64, error) {
	expectedByShard := make([]int, routes.Count)
	for _, market := range markets {
		shard, _ := routes.Shard(string(market))
		expectedByShard[shard]++
	}
	restored := make(map[string]uint64, len(markets))
	foundShard := make([]bool, routes.Count)
	for shardID := 0; shardID < routes.Count; shardID++ {
		bundlePath := shardSnapshotPath(exchangeDataDir(), shardID)
		if _, err := os.Stat(bundlePath); errors.Is(err, os.ErrNotExist) {
			continue
		} else if err != nil {
			return nil, fmt.Errorf("gateway: inspect shard snapshot %d: %w", shardID, err)
		}
		manifest, err := snapshotstore.ReadManifest(snapshotstore.ManifestPath(bundlePath))
		if err != nil {
			return nil, fmt.Errorf("gateway: read shard %d snapshot manifest: %w", shardID, err)
		}
		if manifest.MaxOrderID != 0 {
			if err := orderIDs.Observe(engine.OrderID(manifest.MaxOrderID)); err != nil {
				return nil, err
			}
		}
		headers, _, err := snapshotstore.ReadBundleStream(
			ctx,
			bundlePath,
			expectedByShard[shardID],
			func(header snapshotstore.Header) (*engine.Orderbook, error) {
				book := books[Market(header.Market)]
				if book == nil {
					return nil, fmt.Errorf("gateway: snapshot market %q has no orderbook", header.Market)
				}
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
			return nil, fmt.Errorf("gateway: restore shard %d snapshot: %w", shardID, err)
		}
		for _, header := range headers {
			restored[header.Market] = header.WALIndex
		}
		foundShard[shardID] = true
	}

	base, err := journal.BaseIndex()
	if err != nil {
		return nil, err
	}
	if base == 0 {
		base = 1
	}
	if base > 1 {
		for _, market := range markets {
			shard, _ := routes.Shard(string(market))
			if !foundShard[shard] {
				return nil, fmt.Errorf(
					"gateway: WAL base %d has no snapshot for shard %d (%s)",
					base,
					shard,
					market,
				)
			}
		}
	}
	replayStart := base
	for _, market := range markets {
		start := base
		if index, ok := restored[string(market)]; ok && index+1 > start {
			start = index + 1
		}
		if start < replayStart {
			replayStart = start
		}
	}
	if replayStart == 0 {
		replayStart = 1
	}
	unifiedIndex := uint64(0)
	if unifiedApplier != nil {
		manager, ok := unifiedApplier.accounts.UnifiedTransactions()
		if !ok {
			return nil, errors.New("gateway: unified account transactions unavailable during recovery")
		}
		unifiedIndex = manager.UnifiedCommandIndex()
		if replayStart > unifiedIndex+1 {
			return nil, fmt.Errorf(
				"gateway: command WAL base %d is ahead of unified account snapshot %d",
				replayStart,
				unifiedIndex,
			)
		}
	}
	if err := journal.ReplayTransactionsFrom(replayStart, func(index uint64, tx command.Transaction) error {
		if command.IsAccountOnlyTransaction(tx) {
			if index <= unifiedIndex {
				return nil
			}
			if unifiedApplier == nil {
				return fmt.Errorf(
					"gateway: account-only WAL index %d requires unified account recovery",
					index,
				)
			}
			applyErr := applyUnifiedRecoveryTransaction(
				ctx,
				unifiedApplier,
				index,
				tx,
				nil,
			)
			if applyErr == nil {
				return nil
			}
			if !recoveryDomainError(applyErr) {
				return fmt.Errorf(
					"gateway: recover unified account transaction %d: %w",
					index,
					applyErr,
				)
			}
			logrus.WithError(applyErr).WithField("walIndex", index).
				Warn("sharded recovery deterministic account rejection")
			return nil
		}
		cmd := tx.Command
		if err := orderIDs.Observe(cmd.OrderID); err != nil {
			return err
		}
		snapshotIndex, hasSnapshot := restored[cmd.Market]
		if hasSnapshot && index <= snapshotIndex {
			if unifiedApplier != nil && index > unifiedIndex {
				return fmt.Errorf(
					"gateway: unified account snapshot %d predates orderbook snapshot %d",
					unifiedIndex,
					snapshotIndex,
				)
			}
			return nil
		}
		book := books[Market(cmd.Market)]
		if book == nil {
			return fmt.Errorf("gateway: no recovered orderbook for %q", cmd.Market)
		}
		var applyErr error
		if unifiedApplier != nil && index > unifiedIndex {
			applyErr = applyUnifiedRecoveryTransaction(ctx, unifiedApplier, index, tx, book)
		} else {
			applyErr = applyReplayCommand(book, cmd)
		}
		if applyErr != nil {
			if unifiedApplier != nil && !recoveryDomainError(applyErr) {
				return fmt.Errorf(
					"gateway: recover unified transaction %d: %w",
					index,
					applyErr,
				)
			}
			logrus.WithError(applyErr).WithFields(logrus.Fields{
				"market":   cmd.Market,
				"walIndex": index,
				"orderID":  cmd.OrderID,
			}).Warn("sharded recovery deterministic command rejection")
		}
		return nil
	}); err != nil {
		return nil, fmt.Errorf("gateway: replay sharded command WAL: %w", err)
	}
	lastIndex, err := journal.LastIndex()
	if err != nil {
		return nil, err
	}
	initial := make(map[string]uint64, len(markets))
	for _, market := range markets {
		initial[string(market)] = lastIndex
	}
	return initial, nil
}

func recoveryDomainError(err error) bool {
	return sequencer.IsTransactionDomainError(err) ||
		account.IsDomainError(err) ||
		errors.Is(err, engine.ErrOrderNotFound)
}

func applyReplayCommand(book *engine.Orderbook, cmd command.Command) error {
	_, err := applyReplayCommandWithTrades(book, cmd)
	return err
}

func applyReplayCommandWithTrades(
	book *engine.Orderbook,
	cmd command.Command,
) ([]engine.TradeEvent, error) {
	if err := cmd.ValidateMarketRules(book.MarketRules()); err != nil {
		return nil, err
	}
	switch cmd.Kind {
	case command.KindPlaceLimit:
		return book.PlaceLimitOrderSpec(cmd.Price, cmd.OrderSpec())
	case command.KindPlaceMarket:
		return book.PlaceMarketOrderSpec(cmd.OrderSpec())
	case command.KindCancel:
		return nil, book.CancelOrderByIDAt(cmd.OrderID, cmd.Timestamp)
	case command.KindMove:
		return book.MoveOrderByIDAt(cmd.OrderID, cmd.Price, cmd.Size, cmd.Timestamp)
	default:
		return nil, fmt.Errorf("gateway: unknown replay command kind %d", cmd.Kind)
	}
}

func applyUnifiedRecoveryTransaction(
	ctx context.Context,
	applier *unifiedAccountApplier,
	index uint64,
	tx command.Transaction,
	book *engine.Orderbook,
) error {
	if err := applier.Prepare(ctx, index, tx); err != nil {
		return err
	}
	if command.IsAccountOnlyTransaction(tx) {
		if err := applier.Finalize(ctx, index, tx, nil, nil); err != nil {
			return err
		}
		return nil
	}
	trades, applyErr := applyReplayCommandWithTrades(book, tx.Command)
	if finalizeErr := applier.Finalize(ctx, index, tx, trades, applyErr); finalizeErr != nil {
		return finalizeErr
	}
	if applyErr != nil {
		return sequencer.MarkTransactionDomainError(applyErr)
	}
	return nil
}

func sequencerOptionsFromEnv(initial map[string]uint64) (sequencer.Options, error) {
	options := sequencer.Options{InitialIndexes: initial}
	if len(initial) > 256 {
		options.ApplyQueueDepth = 256
	}
	if value := strings.TrimSpace(os.Getenv("EXCHANGE_SEQUENCER_MAX_BATCH")); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil || parsed <= 0 {
			return sequencer.Options{}, fmt.Errorf("gateway: invalid EXCHANGE_SEQUENCER_MAX_BATCH")
		}
		options.MaxBatch = parsed
	}
	if value := strings.TrimSpace(os.Getenv("EXCHANGE_SEQUENCER_MAX_BATCH_BYTES")); value != "" {
		parsed, err := strconv.ParseInt(value, 10, 64)
		if err != nil || parsed <= 0 {
			return sequencer.Options{}, fmt.Errorf("gateway: invalid EXCHANGE_SEQUENCER_MAX_BATCH_BYTES")
		}
		options.MaxBatchBytes = parsed
	}
	if value := strings.TrimSpace(os.Getenv("EXCHANGE_SEQUENCER_MAX_DELAY")); value != "" {
		parsed, err := time.ParseDuration(value)
		if err != nil || parsed <= 0 {
			return sequencer.Options{}, fmt.Errorf("gateway: invalid EXCHANGE_SEQUENCER_MAX_DELAY")
		}
		options.MaxDelay = parsed
	}
	if value := strings.TrimSpace(os.Getenv("EXCHANGE_SEQUENCER_COMMIT_DELAY")); value != "" {
		parsed, err := time.ParseDuration(value)
		if err != nil || parsed <= 0 {
			return sequencer.Options{}, fmt.Errorf("gateway: invalid EXCHANGE_SEQUENCER_COMMIT_DELAY")
		}
		options.CommitDelay = parsed
	}
	if value := strings.TrimSpace(os.Getenv("EXCHANGE_SEQUENCER_REQUEST_QUEUE_DEPTH")); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil || parsed <= 0 {
			return sequencer.Options{}, fmt.Errorf("gateway: invalid EXCHANGE_SEQUENCER_REQUEST_QUEUE_DEPTH")
		}
		options.RequestQueueDepth = parsed
	}
	if value := strings.TrimSpace(os.Getenv("EXCHANGE_SEQUENCER_MAX_IN_FLIGHT")); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil || parsed <= 0 {
			return sequencer.Options{}, fmt.Errorf("gateway: invalid EXCHANGE_SEQUENCER_MAX_IN_FLIGHT")
		}
		options.MaxInFlight = parsed
	}
	if value := strings.TrimSpace(os.Getenv("EXCHANGE_SEQUENCER_APPLY_QUEUE_DEPTH")); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil || parsed <= 0 {
			return sequencer.Options{}, fmt.Errorf("gateway: invalid EXCHANGE_SEQUENCER_APPLY_QUEUE_DEPTH")
		}
		options.ApplyQueueDepth = parsed
	}
	options.SequentialApply = envBoolOrDefault(
		"EXCHANGE_SEQUENCER_SEQUENTIAL_APPLY",
		true,
	)
	options.ShardedApply = envBoolOrDefault(
		"EXCHANGE_SEQUENCER_SHARDED_APPLY",
		false,
	)
	options.AccountBatch = envBoolOrDefault(
		"EXCHANGE_SEQUENCER_ACCOUNT_BATCH",
		false,
	)
	if value := strings.TrimSpace(os.Getenv("EXCHANGE_SEQUENCER_APPLY_SHARDS")); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil || parsed <= 0 {
			return sequencer.Options{}, fmt.Errorf("gateway: invalid EXCHANGE_SEQUENCER_APPLY_SHARDS")
		}
		options.ApplyShards = parsed
	}
	if value := strings.TrimSpace(os.Getenv("EXCHANGE_SEQUENCER_DEDICATED_MARKETS")); value != "" {
		for _, part := range strings.Split(value, ",") {
			if market := strings.TrimSpace(part); market != "" {
				options.DedicatedMarkets = append(options.DedicatedMarkets, market)
			}
		}
	}
	options.SkipIdleMarketAdvance = envBoolOrDefault(
		"EXCHANGE_SEQUENCER_SKIP_IDLE_ADVANCE",
		true,
	)
	return options, nil
}

func (s *shardedSnapshotter) Run(ctx context.Context) {
	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			captureCtx, cancel := context.WithTimeout(ctx, 10*time.Minute)
			err := s.Capture(captureCtx)
			cancel()
			if err != nil && !errors.Is(err, context.Canceled) {
				logrus.WithError(err).Error("sharded snapshot failed")
			}
		}
	}
}

func (s *shardedSnapshotter) Capture(ctx context.Context) error {
	started := time.Now()
	defer func() {
		s.lastDuration.Store(uint64(time.Since(started)))
	}()
	if _, err := s.sequencer.Barrier(ctx); err != nil {
		return fmt.Errorf("gateway: snapshot sequencer barrier: %w", err)
	}
	globalMinimum := ^uint64(0)
	for _, shard := range s.shards {
		now := time.Now().UnixNano()
		sources := make([]snapshotstore.BookSource, len(shard.markets))
		for i := range shard.markets {
			sources[i] = snapshotstore.BookSource{
				Market:    string(shard.markets[i]),
				Timestamp: now,
				Book:      shard.books[i],
				Gate:      shard.gates[i],
				Sequence:  shard.sequences[i],
			}
		}
		bundlePath := shardSnapshotPath(s.dataDir, shard.id)
		headers, written, err := snapshotstore.WriteBundleStreamWithHeaders(
			ctx,
			bundlePath,
			sources,
			snapshotstore.StreamOptions{
				BufferSize: 256 << 10,
				ChunkSize:  256 << 10,
				Validated:  true,
			},
		)
		if err != nil {
			return err
		}
		minimum := ^uint64(0)
		for _, header := range headers {
			if header.WALIndex < minimum {
				minimum = header.WALIndex
			}
		}
		if minimum == ^uint64(0) {
			minimum = 0
		}
		if err := snapshotstore.WriteManifest(
			snapshotstore.ManifestPath(bundlePath),
			snapshotstore.NewManifest(
				minimum,
				len(headers),
				written,
				s.orderIDs.HighWatermark(),
			),
		); err != nil {
			return err
		}
		if minimum < globalMinimum {
			globalMinimum = minimum
		}
	}
	if globalMinimum == 0 || globalMinimum == ^uint64(0) {
		return nil
	}
	if s.accounts != nil {
		if manager, ok := s.accounts.UnifiedTransactions(); ok {
			if err := s.accounts.CaptureSnapshot(ctx); err != nil {
				return fmt.Errorf("gateway: capture unified account snapshot: %w", err)
			}
			if manager.UnifiedCommandIndex() < globalMinimum {
				return fmt.Errorf(
					"gateway: unified account snapshot %d predates orderbook snapshot %d",
					manager.UnifiedCommandIndex(),
					globalMinimum,
				)
			}
		}
	}
	s.lastWALIndex.Store(globalMinimum)
	if globalMinimum <= s.lastTruncate.Load() {
		return nil
	}
	if err := s.journal.TruncateBefore(globalMinimum + 1); err != nil {
		return err
	}
	s.lastTruncate.Store(globalMinimum)
	return nil
}

func shardSnapshotPath(dataDir string, shardID int) string {
	return filepath.Join(
		dataDir,
		"snapshots",
		shardconfig.Scope(shardID),
		"exchange.bundle",
	)
}
