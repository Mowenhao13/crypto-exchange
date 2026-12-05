package exchangecore

import (
	"context"
	"encoding/binary"
	"fmt"
	"hash/fnv"
	"math"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	persistencecommand "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/command"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/wal"
)

var syncResponsePool = sync.Pool{
	New: func() any {
		return make(chan error, 1)
	},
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
	for symbol := 0; symbol < symbols; symbol++ {
		if symbol%workers != workerID {
			continue
		}
		options := engine.OrderbookOptions{
			KeepTrades:            false,
			LimitPoolCapacity:     benchmarkLimitPoolCapacity,
			PriceNodePoolCapacity: benchmarkPriceNodePoolCapacity,
		}
		if symbol < len(orderPoolCapacities) {
			options.OrderPoolCapacity = orderPoolCapacities[symbol]
		}
		book := engine.NewOrderbookWithOptions(options)
		if err := book.SetMarketRules(engine.MarketRules{
			PriceTick:   1,
			BaseLotSize: 1,
			QuoteStep:   1,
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
		_, err = book.PlaceLimitOrderSpec(benchmarkCommand.Price, spec)
		return err
	case CommandCancel:
		return book.CancelOrderByIDAt(benchmarkCommand.OrderID, timestamp)
	case CommandMove, CommandReduce:
		_, err := book.MoveOrderByIDAt(
			benchmarkCommand.OrderID,
			benchmarkCommand.Price,
			benchmarkCommand.NewSize,
			timestamp,
		)
		return err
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
		persistencecommand.BatchOptions{EncodeShards: e.encodeShards},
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
		_, err := book.PlaceLimitOrderSpec(command.Price, command.OrderSpec())
		if err != nil {
			return fmt.Errorf("benchmark: place %d: %w", command.OrderID, err)
		}
		return nil
	case persistencecommand.KindCancel:
		if err := book.CancelOrderByIDAt(command.OrderID, command.Timestamp); err != nil {
			return fmt.Errorf("benchmark: cancel %d: %w", command.OrderID, err)
		}
		return nil
	case persistencecommand.KindMove:
		if _, err := book.MoveOrderByIDAt(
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
	size float64,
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
	}, nil
}

func benchmarkOrderSpec(
	benchmarkCommand Command,
	size float64,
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
		writeFloat(hasher, &buffer, bestBid)
		writeFloat(hasher, &buffer, bestAsk)
		writeBool(hasher, &buffer, hasBid)
		writeBool(hasher, &buffer, hasAsk)

		snapshot := book.Snapshot()
		hashLevels(hasher, &buffer, snapshot.Asks)
		hashLevels(hasher, &buffer, snapshot.Bids)
	}
	return hasher.Sum64(), nil
}

func hashLevels(hasher interface{ Write([]byte) (int, error) }, buffer *[8]byte, levels []engine.BookLevel) {
	writeUint64(hasher, buffer, uint64(len(levels)))
	for _, level := range levels {
		writeFloat(hasher, buffer, level.Price)
		writeFloat(hasher, buffer, level.TotalVolume)
		writeUint64(hasher, buffer, uint64(len(level.Orders)))
		for _, order := range level.Orders {
			writeUint64(hasher, buffer, order.ID.Uint64())
			writeUint64(hasher, buffer, uint64(order.UserID))
			writeFloat(hasher, buffer, order.Size)
			writeFloat(hasher, buffer, order.OriginalSize)
			writeFloat(hasher, buffer, order.FilledSize)
			writeBool(hasher, buffer, order.Bid)
			writeUint64(hasher, buffer, uint64(order.Status))
		}
	}
}

func writeFloat(hasher interface{ Write([]byte) (int, error) }, buffer *[8]byte, value float64) {
	binary.LittleEndian.PutUint64(buffer[:], math.Float64bits(value))
	_, _ = hasher.Write(buffer[:])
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

type taskRequest struct {
	command     Command
	scheduledNS int64
	latencySink LatencySink
	response    chan<- error
}

type engineWorker struct {
	id              int
	workers         int
	groupCommitSize int
	executor        *bookExecutor
	batchCh         chan batchRequest
	taskCh          chan taskRequest
	done            chan struct{}
}

func newEngineWorker(
	id, workers, symbols, queueSize, groupCommitSize int,
	orderPoolCapacities []int,
	encodeShards int,
	journalMode wal.WriteMode,
) *engineWorker {
	worker := &engineWorker{
		id:              id,
		workers:         workers,
		groupCommitSize: groupCommitSize,
		executor: newBookExecutor(
			id,
			workers,
			symbols,
			orderPoolCapacities,
			encodeShards,
			journalMode,
		),
		batchCh: make(chan batchRequest, 1),
		taskCh:  make(chan taskRequest, queueSize),
		done:    make(chan struct{}),
	}
	go worker.run()
	return worker
}

func (w *engineWorker) run() {
	defer close(w.done)
	for {
		select {
		case batch, ok := <-w.batchCh:
			if !ok {
				return
			}
			assigned := make([]Command, 0, len(batch.commands)/w.workers+1)
			for _, command := range batch.commands {
				if command.Symbol%w.workers == w.id {
					assigned = append(assigned, command)
				}
			}
			if batch.journalPipeline {
				batch.response <- w.executor.executeJournaled(
					batch.ctx,
					assigned,
					batch.groupSize,
					2,
				)
				continue
			}
			if w.executor.journal == nil {
				var result error
				for _, command := range assigned {
					if err := w.executor.execute(command); err != nil {
						result = err
						break
					}
				}
				batch.response <- result
				continue
			}
			batch.response <- w.executor.executeBatch(assigned)
		case task, ok := <-w.taskCh:
			if !ok {
				return
			}
			if w.executor.journal != nil && w.groupCommitSize > 1 {
				tasks := make([]taskRequest, 0, w.groupCommitSize)
				tasks = append(tasks, task)
			drain:
				for len(tasks) < w.groupCommitSize {
					select {
					case next, open := <-w.taskCh:
						if !open {
							break drain
						}
						tasks = append(tasks, next)
					default:
						break drain
					}
				}
				commands := make([]Command, len(tasks))
				for i, pending := range tasks {
					commands[i] = pending.command
				}
				err := w.executor.executeBatch(commands)
				completedNS := time.Now().UnixNano()
				for _, pending := range tasks {
					if pending.latencySink != nil && pending.scheduledNS > 0 {
						pending.latencySink.RecordNanos(completedNS - pending.scheduledNS)
					}
					pending.response <- err
				}
				continue
			}
			err := w.executor.execute(task.command)
			if task.latencySink != nil && task.scheduledNS > 0 {
				task.latencySink.RecordNanos(time.Now().UnixNano() - task.scheduledNS)
			}
			task.response <- err
		}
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
			options.OrderPoolCapacityBySymbol,
			options.JournalEncodeShards,
			options.JournalWriteMode,
		)
		engine.workers[worker] = engineWorker
	}
	if options.Journaling {
		for _, worker := range engine.workers {
			if err := worker.executor.enableJournaling(options.JournalRoot); err != nil {
				engine.Close()
				return nil, fmt.Errorf("benchmark: enable worker journal: %w", err)
			}
		}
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

func journalWriteModeForFamily(family Family) wal.WriteMode {
	if family == FamilyLatencyJournaling {
		return wal.WriteModeInline
	}
	return wal.WriteModeAsync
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
	response := syncResponsePool.Get().(chan error)
	if err := e.SubmitMeasured(ctx, command, 0, nil, response); err != nil {
		syncResponsePool.Put(response)
		return err
	}
	if ctx.Done() == nil {
		err := <-response
		syncResponsePool.Put(response)
		return err
	}
	select {
	case err := <-response:
		syncResponsePool.Put(response)
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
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
	worker := e.workers[command.Symbol%len(e.workers)]
	request := taskRequest{
		command:     command,
		scheduledNS: scheduledNS,
		latencySink: latencySink,
		response:    response,
	}
	if ctx.Done() == nil {
		worker.taskCh <- request
		return nil
	}
	select {
	case worker.taskCh <- request:
		return nil
	case <-ctx.Done():
		return ctx.Err()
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

type EngineSnapshot map[int]engine.BookSnapshot

func (e *Engine) Snapshot() EngineSnapshot {
	result := make(EngineSnapshot, e.symbols)
	for _, worker := range e.workers {
		for symbol, book := range worker.executor.books {
			result[symbol] = book.Snapshot()
		}
	}
	return result
}

func (e *Engine) Restore(snapshot EngineSnapshot) error {
	return e.restore(snapshot, false)
}

// RestoreValidated skips order-level validation already performed by the
// snapshot codec while still rebuilding every orderbook index.
func (e *Engine) RestoreValidated(snapshot EngineSnapshot) error {
	return e.restore(snapshot, true)
}

func (e *Engine) restore(snapshot EngineSnapshot, validated bool) error {
	if len(snapshot) != e.symbols {
		return fmt.Errorf("benchmark: snapshot symbols=%d, expected=%d", len(snapshot), e.symbols)
	}

	type restoreResult struct {
		err error
	}
	results := make(chan restoreResult, len(e.workers))
	var wait sync.WaitGroup
	wait.Add(len(e.workers))
	for _, worker := range e.workers {
		worker := worker
		go func() {
			defer wait.Done()
			for symbol, book := range worker.executor.books {
				bookSnapshot, ok := snapshot[symbol]
				if !ok {
					results <- restoreResult{
						err: fmt.Errorf("benchmark: snapshot missing symbol %d", symbol),
					}
					return
				}
				var err error
				if validated {
					err = book.RestoreValidated(bookSnapshot)
				} else {
					err = book.Restore(bookSnapshot)
				}
				if err != nil {
					results <- restoreResult{
						err: fmt.Errorf("benchmark: restore symbol %d: %w", symbol, err),
					}
					return
				}
			}
			results <- restoreResult{}
		}()
	}
	wait.Wait()
	close(results)
	for result := range results {
		if result.err != nil {
			return result.err
		}
	}
	return nil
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
			close(worker.batchCh)
			close(worker.taskCh)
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
