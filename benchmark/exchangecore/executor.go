package exchangecore

import (
	"context"
	"encoding/binary"
	"fmt"
	"hash"
	"hash/fnv"
	"math"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	persistencecommand "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/command"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/wal"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/ringbuffer/mpsc"
)

const (
	syncReplyPending uint32 = 0
	syncReplyParked  uint32 = 1
	syncReplyDone    uint32 = 2
)

type syncReply struct {
	done atomic.Uint32
	err  error
	ch   chan struct{}
}

var syncReplyPool = sync.Pool{
	New: func() any {
		return &syncReply{
			ch: make(chan struct{}, 1),
		}
	},
}

func (r *syncReply) reset() {
	r.done.Store(syncReplyPending)
	r.err = nil
	select {
	case <-r.ch:
	default:
	}
}

func (r *syncReply) complete(err error) {
	r.err = err
	if r.done.Swap(syncReplyDone) == syncReplyParked {
		select {
		case r.ch <- struct{}{}:
		default:
		}
	}
}

func (r *syncReply) wait(ctx context.Context, workerDone <-chan struct{}) (error, bool) {
	if runtime.GOMAXPROCS(0) > 1 {
		for spin := 0; spin < 2048; spin++ {
			if r.done.Load() == syncReplyDone {
				return r.err, true
			}
			if spin >= 512 && spin&63 == 0 {
				runtime.Gosched()
			}
		}
	} else {
		for spin := 0; spin < 16; spin++ {
			if r.done.Load() == syncReplyDone {
				return r.err, true
			}
			runtime.Gosched()
		}
	}

	if r.done.CompareAndSwap(syncReplyPending, syncReplyParked) {
		if ctx.Done() == nil {
			select {
			case <-r.ch:
			case <-workerDone:
				if r.done.Load() == syncReplyDone {
					return r.err, true
				}
				return fmt.Errorf("benchmark: engine is closed"), false
			}
		} else {
			select {
			case <-r.ch:
			case <-workerDone:
				if r.done.Load() == syncReplyDone {
					return r.err, true
				}
				return fmt.Errorf("benchmark: engine is closed"), false
			case <-ctx.Done():
				return ctx.Err(), false
			}
		}
	}
	for r.done.Load() != syncReplyDone {
		runtime.Gosched()
	}
	return r.err, true
}

const (
	benchmarkLimitPoolCapacity     = 256
	benchmarkPriceNodePoolCapacity = 128
)

type bookExecutor struct {
	workerID      int
	books         map[int]*engine.Orderbook
	booksBySymbol []*engine.Orderbook
	booksByMarket map[string]*engine.Orderbook
	marketNames   []string
	journal       *persistencecommand.Journal
	journalPath   string
	encodeShards  int
	journalMode   wal.WriteMode
}

func newBookExecutor(
	workerID, workers int,
	symbols int,
	orderPoolCapacities []int,
	encodeShards int,
	journalMode wal.WriteMode,
) *bookExecutor {
	books := make(map[int]*engine.Orderbook)
	booksBySymbol := make([]*engine.Orderbook, symbols)
	marketNames := make([]string, symbols)
	booksByMarket := make(map[string]*engine.Orderbook, symbols/workers+1)
	totalOrderPoolCap := 0
	for symbol := 0; symbol < symbols; symbol++ {
		if symbol%workers == workerID && symbol < len(orderPoolCapacities) {
			totalOrderPoolCap += orderPoolCapacities[symbol]
		}
	}
	var workerPool *engine.OrderPool
	if totalOrderPoolCap > 0 {
		workerPool = engine.NewOrderPool(totalOrderPoolCap, 1)
	}
	for symbol := 0; symbol < symbols; symbol++ {
		if symbol%workers != workerID {
			continue
		}
		options := engine.OrderbookOptions{
			KeepTrades:            false,
			SingleWriter:          true,
			LimitPoolCapacity:     benchmarkLimitPoolCapacity,
			PriceNodePoolCapacity: benchmarkPriceNodePoolCapacity,
		}
		if workerPool != nil {
			options.OrderPool = workerPool
			options.OrderPoolShard = 0
		}
		if symbol < len(orderPoolCapacities) {
			options.InitialOrderMapCapacity = orderPoolCapacities[symbol]
		}
		book := engine.NewOrderbookWithOptions(options)
		if err := book.SetMarketRules(engine.MarketRules{
			PriceScale:   0,
			QtyScale:     0,
			QuoteScale:   0,
			PriceTick:    1,
			BaseLotSize:  1,
			QuoteStep:    1,
			ScaleVersion: 1,
		}); err != nil {
			panic(fmt.Sprintf("benchmark: configure orderbook: %v", err))
		}
		market := marketName(symbol)
		books[symbol] = book
		booksBySymbol[symbol] = book
		marketNames[symbol] = market
		booksByMarket[market] = book
	}
	return &bookExecutor{
		workerID:      workerID,
		books:         books,
		booksBySymbol: booksBySymbol,
		booksByMarket: booksByMarket,
		marketNames:   marketNames,
		encodeShards:  encodeShards,
		journalMode:   journalMode,
	}
}

func (e *bookExecutor) enableJournaling(root string) error {
	if root == "" {
		return fmt.Errorf("benchmark: journal root is required")
	}
	path := filepath.Join(root, fmt.Sprintf("worker-%03d", e.workerID))
	journal, err := persistencecommand.Open(path, wal.Options{
		MaxSegmentBytes: 256 << 20,
		WriteMode:       e.journalMode,
	})
	if err != nil {
		return err
	}
	e.journal = journal
	e.journalPath = path
	return nil
}

func (e *bookExecutor) execute(benchmarkCommand Command) error {
	if e.journal == nil {
		if err := e.executeInMemory(benchmarkCommand); err != nil {
			return fmt.Errorf(
				"benchmark: command seq=%d kind=%s order=%d: %w",
				benchmarkCommand.Seq,
				benchmarkCommand.Kind,
				benchmarkCommand.OrderID,
				err,
			)
		}
		return nil
	}

	primitives, err := e.prepareBatch([]Command{benchmarkCommand})
	if err != nil {
		return err
	}
	if e.journal != nil {
		future, err := e.submitJournaled(context.Background(), primitives)
		if err != nil {
			return fmt.Errorf("benchmark: append journal: %w", err)
		}
		if _, err := future.Wait(context.Background()); err != nil {
			return fmt.Errorf("benchmark: wait journal: %w", err)
		}
	}
	if err := e.applyPrepared(primitives); err != nil {
		return fmt.Errorf(
			"benchmark: command seq=%d kind=%s order=%d: %w",
			benchmarkCommand.Seq,
			benchmarkCommand.Kind,
			benchmarkCommand.OrderID,
			err,
		)
	}
	return nil
}

func (e *bookExecutor) executeInMemory(benchmarkCommand Command) error {
	book, err := e.bookForSymbol(benchmarkCommand.Symbol)
	if err != nil {
		return err
	}
	timestamp := benchmarkCommand.Timestamp
	if timestamp <= 0 {
		timestamp = int64(benchmarkCommand.Seq) + 1
	}

	switch benchmarkCommand.Kind {
	case CommandPlace:
		spec, err := benchmarkOrderSpec(benchmarkCommand, benchmarkCommand.Size, timestamp)
		if err != nil {
			return err
		}
		return book.PlaceLimitOrderSpecNoTrades(benchmarkCommand.Price, spec)
	case CommandCancel:
		return book.CancelOrderByIDAt(benchmarkCommand.OrderID, timestamp)
	case CommandMove, CommandReduce:
		return book.MoveOrderByIDAtNoTrades(
			benchmarkCommand.OrderID,
			benchmarkCommand.Price,
			benchmarkCommand.NewSize,
			timestamp,
		)
	default:
		return fmt.Errorf("benchmark: unsupported command kind %d", benchmarkCommand.Kind)
	}
}

func (e *bookExecutor) bookForSymbol(symbol int) (*engine.Orderbook, error) {
	if symbol < 0 || symbol >= len(e.booksBySymbol) || e.booksBySymbol[symbol] == nil {
		return nil, fmt.Errorf(
			"benchmark: symbol %d is not assigned to worker %d",
			symbol,
			e.workerID,
		)
	}
	return e.booksBySymbol[symbol], nil
}

func (e *bookExecutor) prepareBatch(commands []Command) ([]persistencecommand.Command, error) {
	primitives := make([]persistencecommand.Command, 0, len(commands))
	for _, benchmarkCommand := range commands {
		if _, err := e.bookForSymbol(benchmarkCommand.Symbol); err != nil {
			return nil, err
		}
		var err error
		primitives, err = appendCompiledCommand(
			primitives,
			benchmarkCommand,
			e.marketNames[benchmarkCommand.Symbol],
		)
		if err != nil {
			return nil, err
		}
	}
	return primitives, nil
}

func (e *bookExecutor) submitJournaled(
	ctx context.Context,
	primitives []persistencecommand.Command,
) (*wal.AppendFuture, error) {
	return e.journal.AppendBatch(
		ctx,
		primitives,
		persistencecommand.BatchOptions{
			EncodeShards: e.encodeShards,
			SkipIndexes:  true,
		},
	)
}

func (e *bookExecutor) executeBatch(commands []Command) error {
	if e.journal == nil {
		for _, benchmarkCommand := range commands {
			if err := e.execute(benchmarkCommand); err != nil {
				return err
			}
		}
		return nil
	}
	primitives, err := e.prepareBatch(commands)
	if err != nil {
		return err
	}
	if e.journal != nil {
		future, err := e.submitJournaled(context.Background(), primitives)
		if err != nil {
			return fmt.Errorf("benchmark: append journal batch: %w", err)
		}
		if _, err := future.Wait(context.Background()); err != nil {
			return fmt.Errorf("benchmark: wait journal batch: %w", err)
		}
	}
	return e.applyPrepared(primitives)
}

type journaledBatch struct {
	primitives []persistencecommand.Command
	future     *wal.AppendFuture
}

func (e *bookExecutor) executeJournaled(
	ctx context.Context,
	commands []Command,
	groupSize, depth int,
) error {
	if e.journal == nil {
		return fmt.Errorf("benchmark: journaling is not enabled")
	}
	if groupSize < 1 {
		groupSize = len(commands)
	}
	if depth < 2 {
		depth = 2
	}

	inFlight := make([]journaledBatch, 0, depth)
	drainOne := func() error {
		batch := inFlight[0]
		inFlight = inFlight[1:]
		if _, err := batch.future.Wait(ctx); err != nil {
			return fmt.Errorf("benchmark: wait journal batch: %w", err)
		}
		return e.applyPrepared(batch.primitives)
	}

	for start := 0; start < len(commands); start += groupSize {
		end := start + groupSize
		if end > len(commands) {
			end = len(commands)
		}
		primitives, err := e.prepareBatch(commands[start:end])
		if err != nil {
			return err
		}
		future, err := e.submitJournaled(ctx, primitives)
		if err != nil {
			return fmt.Errorf("benchmark: append journal batch: %w", err)
		}
		inFlight = append(inFlight, journaledBatch{
			primitives: primitives,
			future:     future,
		})
		if len(inFlight) >= depth {
			if err := drainOne(); err != nil {
				return err
			}
		}
	}
	for len(inFlight) > 0 {
		if err := drainOne(); err != nil {
			return err
		}
	}
	return nil
}

func (e *bookExecutor) applyPrepared(primitives []persistencecommand.Command) error {
	for _, primitive := range primitives {
		if err := e.applyPrimitive(primitive); err != nil {
			return err
		}
	}
	return nil
}

func (e *bookExecutor) applyPrimitive(command persistencecommand.Command) error {
	book := e.booksByMarket[command.Market]
	if book == nil {
		return fmt.Errorf("benchmark: missing book for market %s", command.Market)
	}
	switch command.Kind {
	case persistencecommand.KindPlaceLimit:
		if err := book.PlaceLimitOrderSpecNoTrades(command.Price, command.OrderSpec()); err != nil {
			return fmt.Errorf("benchmark: place %d: %w", command.OrderID, err)
		}
		return nil
	case persistencecommand.KindCancel:
		if err := book.CancelOrderByIDAt(command.OrderID, command.Timestamp); err != nil {
			return fmt.Errorf("benchmark: cancel %d: %w", command.OrderID, err)
		}
		return nil
	case persistencecommand.KindMove:
		if err := book.MoveOrderByIDAtNoTrades(
			command.OrderID,
			command.Price,
			command.Size,
			command.Timestamp,
		); err != nil {
			return fmt.Errorf("benchmark: move %d: %w", command.OrderID, err)
		}
		return nil
	default:
		return fmt.Errorf("benchmark: unsupported primitive kind %d", command.Kind)
	}
}

func appendCompiledCommand(
	dst []persistencecommand.Command,
	benchmarkCommand Command,
	market string,
) ([]persistencecommand.Command, error) {
	timestamp := benchmarkCommand.Timestamp
	if timestamp <= 0 {
		timestamp = int64(benchmarkCommand.Seq) + 1
	}

	switch benchmarkCommand.Kind {
	case CommandPlace:
		place, err := compilePlace(
			benchmarkCommand,
			market,
			timestamp,
			benchmarkCommand.Size,
		)
		if err != nil {
			return nil, err
		}
		return append(dst, place), nil
	case CommandCancel:
		return append(dst, persistencecommand.Command{
			Kind:      persistencecommand.KindCancel,
			Market:    market,
			OrderID:   benchmarkCommand.OrderID,
			UserID:    benchmarkCommand.UserID,
			Timestamp: timestamp,
		}), nil
	case CommandMove, CommandReduce:
		if benchmarkCommand.NewSize <= 0 {
			return nil, fmt.Errorf(
				"benchmark: order %d has non-positive new size %v",
				benchmarkCommand.OrderID,
				benchmarkCommand.NewSize,
			)
		}
		return append(dst, persistencecommand.Command{
			Kind:         persistencecommand.KindMove,
			Market:       market,
			OrderID:      benchmarkCommand.OrderID,
			UserID:       benchmarkCommand.UserID,
			Size:         benchmarkCommand.NewSize,
			Price:        benchmarkCommand.Price,
			Bid:          benchmarkCommand.Bid,
			Timestamp:    timestamp,
			QuantityUnit: engine.QuantityUnitBase,
			TimeInForce:  engine.TimeInForceGTC,
		}), nil
	default:
		return nil, fmt.Errorf("benchmark: unsupported command kind %d", benchmarkCommand.Kind)
	}
}

func compilePlace(
	benchmarkCommand Command,
	market string,
	timestamp int64,
	size engine.QtyLots,
) (persistencecommand.Command, error) {
	timeInForce := engine.TimeInForceGTC
	switch benchmarkCommand.OrderType {
	case BenchmarkGTC, 0:
	case BenchmarkIOC:
		timeInForce = engine.TimeInForceIOC
	case BenchmarkFOKBudget:
		// exchange-core's budget FOK is represented with the Go engine's
		// base-quantity FOK; size is generated conservatively in base units.
		timeInForce = engine.TimeInForceFOK
	default:
		return persistencecommand.Command{}, fmt.Errorf(
			"benchmark: unsupported order type %d",
			benchmarkCommand.OrderType,
		)
	}
	if size <= 0 {
		return persistencecommand.Command{}, fmt.Errorf(
			"benchmark: order %d has non-positive size %v",
			benchmarkCommand.OrderID,
			size,
		)
	}
	return persistencecommand.Command{
		Kind:         persistencecommand.KindPlaceLimit,
		Market:       market,
		OrderID:      benchmarkCommand.OrderID,
		UserID:       benchmarkCommand.UserID,
		Size:         size,
		Price:        benchmarkCommand.Price,
		Bid:          benchmarkCommand.Bid,
		Timestamp:    timestamp,
		QuantityUnit: engine.QuantityUnitBase,
		TimeInForce:  timeInForce,
		PriceScale:   0,
		QtyScale:     0,
		QuoteScale:   0,
		ScaleVersion: 1,
	}, nil
}

func benchmarkOrderSpec(
	benchmarkCommand Command,
	size engine.QtyLots,
	timestamp int64,
) (engine.OrderSpec, error) {
	timeInForce := engine.TimeInForceGTC
	switch benchmarkCommand.OrderType {
	case BenchmarkGTC, 0:
	case BenchmarkIOC:
		timeInForce = engine.TimeInForceIOC
	case BenchmarkFOKBudget:
		timeInForce = engine.TimeInForceFOK
	default:
		return engine.OrderSpec{}, fmt.Errorf(
			"benchmark: unsupported order type %d",
			benchmarkCommand.OrderType,
		)
	}
	if size <= 0 {
		return engine.OrderSpec{}, fmt.Errorf(
			"benchmark: order %d has non-positive size %v",
			benchmarkCommand.OrderID,
			size,
		)
	}
	return engine.OrderSpec{
		ID:           benchmarkCommand.OrderID,
		UserID:       benchmarkCommand.UserID,
		Size:         size,
		Bid:          benchmarkCommand.Bid,
		Timestamp:    timestamp,
		Type:         engine.OrderTypeLimit,
		QuantityUnit: engine.QuantityUnitBase,
		TimeInForce:  timeInForce,
		PriceScale:   0,
		QtyScale:     0,
		QuoteScale:   0,
		ScaleVersion: 1,
	}, nil
}

func marketName(symbol int) string {
	return "S" + strconv.Itoa(symbol)
}

func (e *bookExecutor) hash() (uint64, error) {
	symbols := make([]int, 0, len(e.books))
	for symbol := range e.books {
		symbols = append(symbols, symbol)
	}
	sort.Ints(symbols)

	hasher := fnv.New64a()
	var buffer [8]byte
	for _, symbol := range symbols {
		book := e.books[symbol]
		bestBid, hasBid := book.BestBidPrice()
		bestAsk, hasAsk := book.BestAskPrice()
		if hasBid && hasAsk && bestBid >= bestAsk {
			return 0, fmt.Errorf(
				"benchmark: crossed book symbol=%d bid=%v ask=%v",
				symbol,
				bestBid,
				bestAsk,
			)
		}
		writeUint64(hasher, &buffer, uint64(symbol))
		writeUint64(hasher, &buffer, uint64(bestBid))
		writeUint64(hasher, &buffer, uint64(bestAsk))
		writeBool(hasher, &buffer, hasBid)
		writeBool(hasher, &buffer, hasAsk)

		hashBookSide(book, false, hasher, &buffer)
		hashBookSide(book, true, hasher, &buffer)
	}
	return hasher.Sum64(), nil
}

func hashBookSide(book *engine.Orderbook, bid bool, hasher hash.Hash64, buffer *[8]byte) {
	book.VisitSide(
		bid,
		func(levelCount int) {
			writeUint64(hasher, buffer, uint64(levelCount))
		},
		func(price engine.PriceTicks, totalVolume engine.QtyLots, orderCount int) {
			writeUint64(hasher, buffer, uint64(price))
			writeUint64(hasher, buffer, uint64(totalVolume))
			writeUint64(hasher, buffer, uint64(orderCount))
		},
		func(order engine.OrderSnapshot) {
			writeUint64(hasher, buffer, order.ID.Uint64())
			writeUint64(hasher, buffer, uint64(order.UserID))
			writeUint64(hasher, buffer, uint64(order.Size))
			writeUint64(hasher, buffer, uint64(order.OriginalSize))
			writeUint64(hasher, buffer, uint64(order.FilledSize))
			writeBool(hasher, buffer, order.Bid)
			writeUint64(hasher, buffer, uint64(order.Status))
		},
	)
}

func writeUint64(hasher interface{ Write([]byte) (int, error) }, buffer *[8]byte, value uint64) {
	binary.LittleEndian.PutUint64(buffer[:], value)
	_, _ = hasher.Write(buffer[:])
}

func writeBool(hasher interface{ Write([]byte) (int, error) }, buffer *[8]byte, value bool) {
	if value {
		writeUint64(hasher, buffer, 1)
		return
	}
	writeUint64(hasher, buffer, 0)
}

type batchRequest struct {
	ctx             context.Context
	commands        []Command
	groupSize       int
	journalPipeline bool
	response        chan error
}

type LatencySink interface {
	RecordNanos(nanos int64)
}

type commandCompletion struct {
	remaining atomic.Int64
	errors    atomic.Uint64
	done      chan struct{}
}

func newCommandCompletion(total int) *commandCompletion {
	completion := &commandCompletion{
		done: make(chan struct{}),
	}
	completion.remaining.Store(int64(total))
	if total == 0 {
		close(completion.done)
	}
	return completion
}

func (c *commandCompletion) complete(err error) {
	if err != nil {
		c.errors.Add(1)
	}
	if c.remaining.Add(-1) == 0 {
		close(c.done)
	}
}

func (c *commandCompletion) wait() int {
	<-c.done
	return int(c.errors.Load())
}

type taskRequest struct {
	command     Command
	scheduledNS int64
	latencySink LatencySink
	response    chan<- error
	reply       *syncReply
	completion  *commandCompletion
}

type journaledTaskBatch struct {
	tasks      []taskRequest
	primitives []persistencecommand.Command
	results    []error
	future     *wal.AppendFuture
}

type engineWorker struct {
	id                   int
	workers              int
	groupCommitSize      int
	burstGroupSize       int
	journalPipelineDepth int
	maxGroupDuration     time.Duration
	executor             *bookExecutor
	batchCh              chan batchRequest
	batchPending         atomic.Bool
	taskRing             *mpsc.Queue[taskRequest]
	closed               atomic.Bool
	done                 chan struct{}
	spaceAvailable       chan struct{}
	enqueueSpins         int
	idleSpinLimit        int
	// A count, rather than a bool, lets one coalesced wake hand off to the next
	// waiter when the MPSC ring has more than one blocked producer.
	producerWaiters atomic.Uint32
	assignedBuf     []Command
	taskBatchBuf    []taskRequest
	cmdBatchBuf     []Command
	inFlight        []journaledTaskBatch
	freeJournals    []journaledTaskBatch
	groupTimer      *time.Timer
}

func newEngineWorker(
	id, workers, symbols, queueSize, groupCommitSize int,
	burstGroupSize int,
	journalPipelineDepth int,
	maxGroupDuration time.Duration,
	idleSpinLimitOverride int,
	orderPoolCapacities []int,
	encodeShards int,
	journalMode wal.WriteMode,
) *engineWorker {
	enqueueSpins := 0
	procs := runtime.GOMAXPROCS(0)
	if procs > 1 {
		enqueueSpins = 32
	}
	idleSpinLimit := 0
	if procs <= 1 {
		idleSpinLimit = 8
	} else if idleSpinLimitOverride > 0 {
		idleSpinLimit = idleSpinLimitOverride
	} else if workers >= procs {
		idleSpinLimit = 1024
	}
	worker := &engineWorker{
		id:                   id,
		workers:              workers,
		groupCommitSize:      groupCommitSize,
		burstGroupSize:       burstGroupSize,
		journalPipelineDepth: journalPipelineDepth,
		maxGroupDuration:     maxGroupDuration,
		executor: newBookExecutor(
			id,
			workers,
			symbols,
			orderPoolCapacities,
			encodeShards,
			journalMode,
		),
		batchCh:        make(chan batchRequest, 1),
		taskRing:       mpsc.New[taskRequest](uint64(queueSize)),
		done:           make(chan struct{}),
		spaceAvailable: make(chan struct{}, 1),
		enqueueSpins:   enqueueSpins,
		idleSpinLimit:  idleSpinLimit,
	}
	return worker
}

func (w *engineWorker) start() {
	go w.run()
}

func (w *engineWorker) run() {
	defer close(w.done)
	defer func() {
		if w.groupTimer != nil {
			w.groupTimer.Stop()
		}
	}()
	multiP := runtime.GOMAXPROCS(0) > 1
	goschedAfter := maxInt(1, w.idleSpinLimit/4)
	idleSpins := 0
	for {
		if w.journalPipelineEnabled() {
			w.applyReadyJournalBatches()
			if len(w.inFlight) >= w.journalPipelineDepth {
				w.waitAndApplyJournalHead()
				idleSpins = 0
				continue
			}
		}

		task, status := w.taskRing.TryDequeue()
		switch status {
		case mpsc.DequeueReady:
			idleSpins = 0
			w.signalProducerSpace()
			w.handleTask(task)
			continue
		case mpsc.DequeuePending:
			idleSpins = 0
			if !multiP {
				runtime.Gosched()
			}
			continue
		}

		if w.batchPending.Load() && w.batchPending.Swap(false) {
			batch := <-w.batchCh
			idleSpins = 0
			if w.journalPipelineEnabled() {
				w.flushJournalPipeline()
			}
			w.handleBatch(batch)
			continue
		}

		if w.closed.Load() && w.taskRing.Len() == 0 && !w.batchPending.Load() {
			if !w.journalPipelineEnabled() || len(w.inFlight) == 0 {
				return
			}
			w.waitAndApplyJournalHead()
			continue
		}

		if w.journalPipelineEnabled() && len(w.inFlight) > 0 {
			w.waitAndApplyJournalHead()
			idleSpins = 0
			continue
		}

		if multiP {
			if idleSpins < w.idleSpinLimit {
				idleSpins++
				if idleSpins >= goschedAfter && idleSpins&63 == 0 {
					runtime.Gosched()
				}
				continue
			}
		} else if idleSpins < w.idleSpinLimit {
			idleSpins++
			runtime.Gosched()
			continue
		}

		if !w.batchPending.Load() && !w.closed.Load() {
			w.taskRing.Wait(nil)
		}
		idleSpins = 0
	}
}

func (w *engineWorker) journalPipelineEnabled() bool {
	return w.executor.journal != nil &&
		w.executor.journalMode == wal.WriteModeAsync &&
		w.groupCommitSize > 1 &&
		w.journalPipelineDepth > 0
}

func (w *engineWorker) submitTaskBatch(first taskRequest) {
	limit := w.nextJournalBatchLimit()
	batch := w.acquireJournalBatch()
	tasks := w.collectTaskBatch(
		batch.tasks,
		first,
		limit,
		len(w.inFlight) == 0 && limit == w.groupCommitSize,
	)
	batch.tasks = tasks
	primitives, err := w.prepareTaskBatch(batch.primitives, tasks)
	if err != nil {
		w.completeTaskBatch(tasks, err)
		w.releaseJournalBatch(batch)
		return
	}
	batch.primitives = primitives
	future, err := w.executor.submitJournaled(context.Background(), primitives)
	if err != nil {
		w.completeTaskBatch(tasks, fmt.Errorf("benchmark: append journal batch: %w", err))
		w.releaseJournalBatch(batch)
		return
	}

	batch.future = future
	w.inFlight = append(w.inFlight, batch)
	w.applyReadyJournalBatches()
	if len(w.inFlight) >= w.journalPipelineDepth {
		w.waitAndApplyJournalHead()
	}
}

func (w *engineWorker) nextJournalBatchLimit() int {
	if w.burstGroupSize <= w.groupCommitSize {
		return w.groupCommitSize
	}
	if w.taskRing.Len() >= uint64(w.groupCommitSize) {
		return w.burstGroupSize
	}
	return w.groupCommitSize
}

func (w *engineWorker) collectTaskBatch(
	dst []taskRequest,
	first taskRequest,
	limit int,
	waitForMore bool,
) []taskRequest {
	tasks := dst[:0]
	tasks = append(tasks, first)
	if limit <= 1 || w.maxGroupDuration <= 0 || !waitForMore {
		for len(tasks) < limit {
			next, status := w.taskRing.TryDequeue()
			switch status {
			case mpsc.DequeueReady:
				w.signalProducerSpace()
				tasks = append(tasks, next)
			case mpsc.DequeuePending:
				runtime.Gosched()
			default:
				return tasks
			}
		}
		return tasks
	}

	deadline := time.Now().Add(w.maxGroupDuration)
	for len(tasks) < limit {
		next, status := w.taskRing.TryDequeue()
		switch status {
		case mpsc.DequeueReady:
			w.signalProducerSpace()
			tasks = append(tasks, next)
		case mpsc.DequeuePending:
			if !time.Now().Before(deadline) {
				return tasks
			}
			runtime.Gosched()
		default:
			if w.closed.Load() {
				return tasks
			}
			remaining := time.Until(deadline)
			if remaining <= 0 {
				return tasks
			}
			if !w.waitForGroupTask(remaining) {
				return tasks
			}
		}
	}
	return tasks
}

func (w *engineWorker) waitForGroupTask(timeout time.Duration) bool {
	if w.groupTimer == nil {
		w.groupTimer = time.NewTimer(timeout)
	} else {
		w.groupTimer.Reset(timeout)
	}
	notified := w.taskRing.Wait(w.groupTimer.C)
	if !w.groupTimer.Stop() {
		select {
		case <-w.groupTimer.C:
		default:
		}
	}
	return notified
}

func (w *engineWorker) prepareTaskBatch(
	dst []persistencecommand.Command,
	tasks []taskRequest,
) ([]persistencecommand.Command, error) {
	primitives := dst[:0]
	for i := range tasks {
		command := tasks[i].command
		if _, err := w.executor.bookForSymbol(command.Symbol); err != nil {
			return nil, err
		}
		var err error
		primitives, err = appendCompiledCommand(
			primitives,
			command,
			w.executor.marketNames[command.Symbol],
		)
		if err != nil {
			return nil, err
		}
	}
	return primitives, nil
}

func (w *engineWorker) applyReadyJournalBatches() {
	for len(w.inFlight) > 0 {
		select {
		case <-w.inFlight[0].future.Done():
			w.finishJournalHead()
		default:
			return
		}
	}
}

func (w *engineWorker) waitAndApplyJournalHead() {
	if len(w.inFlight) == 0 {
		return
	}
	w.finishJournalHead()
}

func (w *engineWorker) finishJournalHead() {
	batch := w.inFlight[0]
	w.inFlight[0] = journaledTaskBatch{}
	w.inFlight = w.inFlight[1:]
	_, err := batch.future.Wait(context.Background())
	if err != nil {
		w.completeTaskBatch(
			batch.tasks,
			fmt.Errorf("benchmark: wait journal batch: %w", err),
		)
	} else {
		results := batch.results[:len(batch.primitives)]
		clear(results)
		for i := range batch.primitives {
			results[i] = w.executor.applyPrimitive(batch.primitives[i])
		}
		w.completeTaskBatchResults(batch.tasks, results)
	}
	w.releaseJournalBatch(batch)
}

func (w *engineWorker) flushJournalPipeline() {
	for len(w.inFlight) > 0 {
		w.waitAndApplyJournalHead()
	}
}

func (w *engineWorker) completeTaskBatch(tasks []taskRequest, err error) {
	results := make([]error, len(tasks))
	for i := range results {
		results[i] = err
	}
	w.completeTaskBatchResults(tasks, results)
}

func (w *engineWorker) completeTaskBatchResults(tasks []taskRequest, results []error) {
	completedNS := time.Now().UnixNano()
	for i := range tasks {
		pending := tasks[i]
		if pending.latencySink != nil && pending.scheduledNS > 0 {
			pending.latencySink.RecordNanos(completedNS - pending.scheduledNS)
		}
		notifyTaskCompletion(pending, results[i])
	}
}

func (w *engineWorker) acquireJournalBatch() journaledTaskBatch {
	if count := len(w.freeJournals); count > 0 {
		batch := w.freeJournals[count-1]
		w.freeJournals[count-1] = journaledTaskBatch{}
		w.freeJournals = w.freeJournals[:count-1]
		return batch
	}
	capacity := w.journalBatchCapacity()
	return journaledTaskBatch{
		tasks:      make([]taskRequest, 0, capacity),
		primitives: make([]persistencecommand.Command, 0, capacity),
		results:    make([]error, capacity),
	}
}

func (w *engineWorker) journalBatchCapacity() int {
	if w.burstGroupSize > w.groupCommitSize {
		return w.burstGroupSize
	}
	return w.groupCommitSize
}

func (w *engineWorker) releaseJournalBatch(batch journaledTaskBatch) {
	clear(batch.tasks)
	clear(batch.primitives)
	clear(batch.results)
	batch.tasks = batch.tasks[:0]
	batch.primitives = batch.primitives[:0]
	batch.future = nil
	w.freeJournals = append(w.freeJournals, batch)
}

func (w *engineWorker) handleBatch(batch batchRequest) {
	if !batch.journalPipeline && w.executor.journal == nil {
		var result error
		for i := range batch.commands {
			if batch.commands[i].Symbol%w.workers != w.id {
				continue
			}
			if err := w.executor.executeInMemory(batch.commands[i]); err != nil {
				result = fmt.Errorf(
					"benchmark: command seq=%d kind=%s order=%d: %w",
					batch.commands[i].Seq,
					batch.commands[i].Kind,
					batch.commands[i].OrderID,
					err,
				)
				break
			}
		}
		batch.response <- result
		return
	}

	assigned := w.assignedBuf[:0]
	for i := range batch.commands {
		if batch.commands[i].Symbol%w.workers == w.id {
			assigned = append(assigned, batch.commands[i])
		}
	}
	w.assignedBuf = assigned
	if batch.journalPipeline {
		batch.response <- w.executor.executeJournaled(
			batch.ctx,
			assigned,
			batch.groupSize,
			w.journalPipelineDepth,
		)
		return
	}
	batch.response <- w.executor.executeBatch(assigned)
}

func (w *engineWorker) handleTask(task taskRequest) {
	if w.journalPipelineEnabled() {
		w.submitTaskBatch(task)
		return
	}
	if w.executor.journal != nil && w.groupCommitSize > 1 {
		tasks := append(w.taskBatchBuf[:0], task)
	drain:
		for len(tasks) < w.groupCommitSize {
			next, status := w.taskRing.TryDequeue()
			switch status {
			case mpsc.DequeueReady:
				w.signalProducerSpace()
				tasks = append(tasks, next)
			case mpsc.DequeuePending:
				runtime.Gosched()
			default:
				break drain
			}
		}
		w.taskBatchBuf = tasks
		commands := w.cmdBatchBuf[:0]
		for i := range tasks {
			commands = append(commands, tasks[i].command)
		}
		w.cmdBatchBuf = commands
		err := w.executor.executeBatch(commands)
		completedNS := time.Now().UnixNano()
		for i := range tasks {
			pending := tasks[i]
			if pending.latencySink != nil && pending.scheduledNS > 0 {
				pending.latencySink.RecordNanos(completedNS - pending.scheduledNS)
			}
			notifyTaskCompletion(pending, err)
		}
		return
	}

	err := w.executor.execute(task.command)
	if task.latencySink != nil && task.scheduledNS > 0 {
		task.latencySink.RecordNanos(time.Now().UnixNano() - task.scheduledNS)
	}
	notifyTaskCompletion(task, err)
}

func (w *engineWorker) signalProducerSpace() {
	if w.producerWaiters.Load() == 0 {
		return
	}
	select {
	case w.spaceAvailable <- struct{}{}:
	default:
	}
}

func notifyTaskCompletion(task taskRequest, err error) {
	if task.completion != nil {
		task.completion.complete(err)
		return
	}
	if task.reply != nil {
		task.reply.complete(err)
		return
	}
	if task.response != nil {
		task.response <- err
	}
}

type EngineOptions struct {
	MatchingEngines           int
	RingBufferSize            int
	GroupCommitSize           int
	Journaling                bool
	JournalRoot               string
	JournalEncodeShards       int
	JournalWriteMode          wal.WriteMode
	JournalPipelineDepth      int
	JournalBurstGroupSize     int
	MaxGroupDuration          time.Duration
	WorkerIdleSpinLimit       int
	OrderPoolCapacityBySymbol []int
}

type Engine struct {
	workers   []*engineWorker
	symbols   int
	queueSize int
	options   EngineOptions
	closeOnce sync.Once
}

func NewEngine(plan DataPlan, options EngineOptions) (*Engine, error) {
	if options.MatchingEngines < 1 {
		options.MatchingEngines = 1
	}
	if options.RingBufferSize < 1 {
		options.RingBufferSize = 1024
	}
	if options.GroupCommitSize < 1 {
		options.GroupCommitSize = 1
	}
	if options.JournalEncodeShards < 1 {
		options.JournalEncodeShards = defaultJournalEncodeShards(options.MatchingEngines)
	}
	if options.JournalWriteMode == "" {
		options.JournalWriteMode = wal.WriteModeAsync
	}
	if options.JournalWriteMode != wal.WriteModeAsync &&
		options.JournalWriteMode != wal.WriteModeInline {
		return nil, fmt.Errorf("benchmark: unsupported journal write mode %q", options.JournalWriteMode)
	}
	if options.JournalPipelineDepth < 1 {
		options.JournalPipelineDepth = 4
	}
	if options.JournalBurstGroupSize < options.GroupCommitSize {
		options.JournalBurstGroupSize = options.GroupCommitSize
	}
	if options.MaxGroupDuration <= 0 {
		options.MaxGroupDuration = 10 * time.Microsecond
	}
	if len(options.OrderPoolCapacityBySymbol) != 0 &&
		len(options.OrderPoolCapacityBySymbol) != plan.Symbols {
		return nil, fmt.Errorf(
			"benchmark: order pool capacities=%d, expected symbols=%d",
			len(options.OrderPoolCapacityBySymbol),
			plan.Symbols,
		)
	}
	engine := &Engine{
		workers:   make([]*engineWorker, options.MatchingEngines),
		symbols:   plan.Symbols,
		queueSize: options.RingBufferSize,
		options:   options,
	}
	for worker := 0; worker < options.MatchingEngines; worker++ {
		engineWorker := newEngineWorker(
			worker,
			options.MatchingEngines,
			plan.Symbols,
			options.RingBufferSize,
			options.GroupCommitSize,
			options.JournalBurstGroupSize,
			options.JournalPipelineDepth,
			options.MaxGroupDuration,
			options.WorkerIdleSpinLimit,
			options.OrderPoolCapacityBySymbol,
			options.JournalEncodeShards,
			options.JournalWriteMode,
		)
		engine.workers[worker] = engineWorker
	}
	if options.Journaling {
		for _, worker := range engine.workers {
			if err := worker.executor.enableJournaling(options.JournalRoot); err != nil {
				for _, initialized := range engine.workers {
					if initialized.executor.journal != nil {
						_ = initialized.executor.journal.Close()
					}
				}
				return nil, fmt.Errorf("benchmark: enable worker journal: %w", err)
			}
		}
	}
	for _, worker := range engine.workers {
		worker.start()
	}
	return engine, nil
}

func defaultJournalEncodeShards(workers int) int {
	const maxEncodeShardsPerWorker = 4
	if workers < 1 {
		workers = 1
	}
	shards := runtime.GOMAXPROCS(0) / workers
	if shards < 1 {
		shards = 1
	}
	if shards > maxEncodeShardsPerWorker {
		shards = maxEncodeShardsPerWorker
	}
	return shards
}

func journalWriteModeForFamily(_ Family) wal.WriteMode {
	return wal.WriteModeAsync
}

func configuredJournalWriteMode(scenario Scenario) wal.WriteMode {
	if scenario.Performance.JournalWriteMode != "" {
		return wal.WriteMode(scenario.Performance.JournalWriteMode)
	}
	return journalWriteModeForFamily(scenario.Family)
}

// recommendedOrderPoolCapacities tracks the maximum simultaneously live GTC
// orders per symbol. This is a conservative upper bound because maker fills can
// release prefill slots earlier. The extra slot covers the in-flight order
// acquired before PlaceLimitOrderSpec either rests or terminates.
func recommendedOrderPoolCapacities(workload Workload) []int {
	symbols := workload.Plan.Symbols
	if symbols < 1 {
		return nil
	}

	live := make([]int, symbols)
	peak := make([]int, symbols)
	observe := func(symbol int) {
		if live[symbol] > peak[symbol] {
			peak[symbol] = live[symbol]
		}
	}

	for _, command := range workload.Fill {
		live[command.Symbol]++
		observe(command.Symbol)
	}
	for _, command := range workload.Benchmark {
		switch command.Kind {
		case CommandPlace:
			if command.OrderType == BenchmarkGTC || command.OrderType == 0 {
				live[command.Symbol]++
			}
		case CommandCancel:
			if live[command.Symbol] > 0 {
				live[command.Symbol]--
			}
		}
		observe(command.Symbol)
	}

	capacities := make([]int, symbols)
	for symbol := range capacities {
		capacities[symbol] = maxInt(1, peak[symbol]+1)
	}
	return capacities
}

func (e *Engine) ExecuteBatch(ctx context.Context, commands []Command) (uint64, error) {
	if err := e.ExecuteOnly(ctx, commands); err != nil {
		return 0, err
	}
	return e.Hash()
}

func (e *Engine) ExecuteOnly(ctx context.Context, commands []Command) error {
	if ctx == nil {
		ctx = context.Background()
	}
	responses := make(chan error, len(e.workers))
	for _, worker := range e.workers {
		select {
		case worker.batchCh <- batchRequest{
			ctx:      ctx,
			commands: commands,
			response: responses,
		}:
			worker.batchPending.Store(true)
			worker.taskRing.Notify()
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	for range e.workers {
		select {
		case err := <-responses:
			if err != nil {
				return err
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// ExecuteJournaled runs ordered per-worker WAL pipelines. The next batch is
// encoded and submitted while the previous batch waits for fdatasync.
func (e *Engine) ExecuteJournaled(
	ctx context.Context,
	commands []Command,
	groupSize int,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if !e.options.Journaling {
		return fmt.Errorf("benchmark: journaling is not enabled")
	}
	responses := make(chan error, len(e.workers))
	for _, worker := range e.workers {
		select {
		case worker.batchCh <- batchRequest{
			ctx:             ctx,
			commands:        commands,
			groupSize:       groupSize,
			journalPipeline: true,
			response:        responses,
		}:
			worker.batchPending.Store(true)
			worker.taskRing.Notify()
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	for range e.workers {
		select {
		case err := <-responses:
			if err != nil {
				return err
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func (e *Engine) SubmitSync(ctx context.Context, command Command) error {
	if ctx == nil {
		ctx = context.Background()
	}
	reply := syncReplyPool.Get().(*syncReply)
	reply.reset()
	worker := e.workers[command.Symbol%len(e.workers)]
	request := taskRequest{
		command: command,
		reply:   reply,
	}
	if err := e.enqueueTask(ctx, worker, request); err != nil {
		syncReplyPool.Put(reply)
		return err
	}
	err, reusable := reply.wait(ctx, worker.done)
	if reusable {
		syncReplyPool.Put(reply)
	}
	return err
}

func (e *Engine) Submit(ctx context.Context, command Command, response chan<- error) error {
	return e.SubmitMeasured(ctx, command, 0, nil, response)
}

func (e *Engine) SubmitMeasured(
	ctx context.Context,
	command Command,
	scheduledNS int64,
	latencySink LatencySink,
	response chan<- error,
) error {
	return e.submitMeasured(ctx, command, scheduledNS, latencySink, response, nil)
}

func (e *Engine) submitMeasuredTracked(
	ctx context.Context,
	command Command,
	scheduledNS int64,
	latencySink LatencySink,
	completion *commandCompletion,
) error {
	return e.submitMeasured(ctx, command, scheduledNS, latencySink, nil, completion)
}

func (e *Engine) submitMeasured(
	ctx context.Context,
	command Command,
	scheduledNS int64,
	latencySink LatencySink,
	response chan<- error,
	completion *commandCompletion,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	worker := e.workers[command.Symbol%len(e.workers)]
	request := taskRequest{
		command:     command,
		scheduledNS: scheduledNS,
		latencySink: latencySink,
		response:    response,
		completion:  completion,
	}
	return e.enqueueTask(ctx, worker, request)
}

func (e *Engine) enqueueTask(ctx context.Context, worker *engineWorker, request taskRequest) error {
	spins := 0
	for {
		if worker.closed.Load() {
			return fmt.Errorf("benchmark: engine is closed")
		}
		if worker.taskRing.TryEnqueue(request) {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		if spins < worker.enqueueSpins {
			spins++
			continue
		}

		worker.producerWaiters.Add(1)
		for {
			if worker.closed.Load() {
				worker.producerWaiters.Add(^uint32(0))
				return fmt.Errorf("benchmark: engine is closed")
			}
			if worker.taskRing.TryEnqueue(request) {
				worker.producerWaiters.Add(^uint32(0))
				if worker.producerWaiters.Load() > 0 &&
					worker.taskRing.Len() < worker.taskRing.Capacity() {
					worker.signalProducerSpace()
				}
				return nil
			}
			select {
			case <-ctx.Done():
				worker.producerWaiters.Add(^uint32(0))
				return ctx.Err()
			case <-worker.spaceAvailable:
			case <-worker.done:
				worker.producerWaiters.Add(^uint32(0))
				return fmt.Errorf("benchmark: engine is closed")
			}
		}
	}
}

func (e *Engine) Hash() (uint64, error) {
	type workerHash struct {
		id   int
		hash uint64
	}
	results := make(chan workerHash, len(e.workers))
	errs := make(chan error, len(e.workers))
	for _, worker := range e.workers {
		go func(worker *engineWorker) {
			hash, err := worker.executor.hash()
			if err != nil {
				errs <- err
				return
			}
			results <- workerHash{id: worker.id, hash: hash}
		}(worker)
	}

	hasher := fnv.New64a()
	var buffer [8]byte
	hashes := make([]uint64, len(e.workers))
	for range e.workers {
		select {
		case err := <-errs:
			return 0, err
		case result := <-results:
			hashes[result.id] = result.hash
		}
	}
	for _, hash := range hashes {
		writeUint64(hasher, &buffer, hash)
	}
	return hasher.Sum64(), nil
}

func (e *Engine) JournalPaths() []string {
	paths := make([]string, 0, len(e.workers))
	for _, worker := range e.workers {
		if worker.executor.journalPath != "" {
			paths = append(paths, worker.executor.journalPath)
		}
	}
	return paths
}

func (e *Engine) JournalIndexes() ([]uint64, error) {
	indexes := make([]uint64, 0, len(e.workers))
	for _, worker := range e.workers {
		if worker.executor.journal == nil {
			indexes = append(indexes, 0)
			continue
		}
		index, err := worker.executor.journal.LastIndex()
		if err != nil {
			return nil, err
		}
		indexes = append(indexes, index)
	}
	return indexes, nil
}

type JournalMetrics struct {
	Batches                uint64 `json:"batches"`
	Records                uint64 `json:"records"`
	Requests               uint64 `json:"requests"`
	CoalescedRequests      uint64 `json:"coalesced_requests"`
	PayloadBytes           uint64 `json:"payload_bytes"`
	PhysicalWriteBytes     uint64 `json:"physical_write_bytes"`
	WriteCalls             uint64 `json:"write_calls"`
	WriteDurationNS        uint64 `json:"write_duration_ns"`
	WriteMaxNS             uint64 `json:"write_max_ns"`
	SyncCalls              uint64 `json:"sync_calls"`
	SyncDurationNS         uint64 `json:"sync_duration_ns"`
	SyncMaxNS              uint64 `json:"sync_max_ns"`
	SlowSync1ms            uint64 `json:"slow_sync_1ms"`
	SlowSync10ms           uint64 `json:"slow_sync_10ms"`
	QueueDepth             uint64 `json:"queue_depth"`
	MaxQueueDepth          uint64 `json:"max_queue_depth"`
	ProducerWaitCount      uint64 `json:"producer_wait_count"`
	ProducerWaitDurationNS uint64 `json:"producer_wait_duration_ns"`
}

// JournalMetrics returns aggregate WAL writer, sync, queue, and backpressure metrics.
func (e *Engine) JournalMetrics() JournalMetrics {
	var total JournalMetrics
	for _, worker := range e.workers {
		if worker.executor.journal == nil {
			continue
		}
		stats := worker.executor.journal.DetailedStats()
		total.Batches += stats.Batches
		total.Records += stats.Records
		total.Requests += stats.Requests
		total.CoalescedRequests += stats.CoalescedRequests
		total.PayloadBytes += stats.PayloadBytes
		total.PhysicalWriteBytes += stats.PhysicalWriteBytes
		total.WriteCalls += stats.WriteCalls
		total.WriteDurationNS += stats.WriteDurationNS
		total.WriteMaxNS = maxUint64(total.WriteMaxNS, stats.WriteMaxNS)
		total.SyncCalls += stats.SyncCalls
		total.SyncDurationNS += stats.SyncDurationNS
		total.SyncMaxNS = maxUint64(total.SyncMaxNS, stats.SyncMaxNS)
		total.SlowSync1ms += stats.SlowSync1ms
		total.SlowSync10ms += stats.SlowSync10ms
		total.QueueDepth += stats.QueueDepth
		total.MaxQueueDepth = maxUint64(total.MaxQueueDepth, stats.MaxQueueDepth)
		total.ProducerWaitCount += stats.ProducerWaitCount
		total.ProducerWaitDurationNS += stats.ProducerWaitDurationNS
	}
	return total
}

// JournalStats returns aggregate durable WAL writer batches and records.
func (e *Engine) JournalStats() (batches, records uint64) {
	metrics := e.JournalMetrics()
	return metrics.Batches, metrics.Records
}

func maxUint64(left, right uint64) uint64 {
	if left > right {
		return left
	}
	return right
}

func (e *Engine) ReplayJournalsFrom(paths []string, indexes []uint64) error {
	if len(paths) != len(e.workers) || len(indexes) != len(e.workers) {
		return fmt.Errorf(
			"benchmark: journal replay workers paths=%d indexes=%d expected=%d",
			len(paths),
			len(indexes),
			len(e.workers),
		)
	}

	type replayResult struct {
		worker int
		err    error
	}
	results := make(chan replayResult, len(e.workers))
	var wait sync.WaitGroup
	wait.Add(len(e.workers))
	for i, worker := range e.workers {
		i, worker := i, worker
		go func() {
			defer wait.Done()
			results <- replayResult{
				worker: i,
				err:    replayWorkerJournal(paths[i], indexes[i], worker),
			}
		}()
	}
	wait.Wait()
	close(results)

	var firstErr error
	for result := range results {
		if result.err != nil && firstErr == nil {
			firstErr = result.err
		}
	}
	if firstErr != nil {
		return firstErr
	}
	return nil
}

func replayWorkerJournal(path string, index uint64, worker *engineWorker) error {
	journal, err := persistencecommand.Open(path, wal.Options{MaxSegmentBytes: 256 << 20})
	if err != nil {
		return fmt.Errorf("benchmark: open journal worker=%d: %w", worker.id, err)
	}
	books := make(map[string]*engine.Orderbook, len(worker.executor.books))
	for symbol, book := range worker.executor.books {
		books[marketName(symbol)] = book
	}
	start := index
	if start != math.MaxUint64 {
		start++
	}
	if err := journal.ReplayOrderbooksFastFrom(start, books, 4_096); err != nil {
		_ = journal.Close()
		return fmt.Errorf("benchmark: replay journal worker=%d: %w", worker.id, err)
	}
	if err := journal.Close(); err != nil {
		return fmt.Errorf("benchmark: close replay journal worker=%d: %w", worker.id, err)
	}
	return nil
}

func (e *Engine) Close() {
	e.closeOnce.Do(func() {
		for _, worker := range e.workers {
			worker.closed.Store(true)
			worker.taskRing.Notify()
		}
		for _, worker := range e.workers {
			<-worker.done
		}
		for _, worker := range e.workers {
			if worker.executor.journal != nil {
				_ = worker.executor.journal.Close()
			}
		}
	})
}
