package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/fixedpoint"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/observability"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/command"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/ingest"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/replay/binance"
	"github.com/sirupsen/logrus"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const defaultSource = "/var/lib/crypto-exchange/market-data/binance/spot/aggTrades/BTCUSDT/monthly/BTCUSDT-aggTrades-2026-10.zip"

type config struct {
	source         string
	socket         string
	market         string
	mode           string
	duration       time.Duration
	orderRate      int
	workers        int
	maxOutstanding int
	spreadBPS      int64
	sizeMultiplier int64
	userID         int64
	userIDs        []int64
	metricsAddr    string
	runDir         string
	statusEvery    time.Duration
	reconnectWait  time.Duration
	requestTimeout time.Duration
}

func main() {
	cfg := config{}
	flag.StringVar(&cfg.source, "source", defaultSource, "Binance aggTrades CSV or ZIP")
	flag.StringVar(&cfg.socket, "socket", "/var/lib/crypto-exchange/soak/ingest.sock", "exchange UDS ingress socket")
	flag.StringVar(&cfg.market, "market", "BTC", "exchange market")
	flag.StringVar(&cfg.mode, "mode", "maker-taker", "workload mode: maker-taker or churn")
	flag.DurationVar(&cfg.duration, "duration", 8*time.Hour, "soak duration")
	flag.IntVar(&cfg.orderRate, "order-rate", 1000, "total new orders per second")
	flag.IntVar(&cfg.workers, "workers", 16, "concurrent UDS clients")
	flag.IntVar(&cfg.maxOutstanding, "max-outstanding", 4096, "maximum live synthetic orders")
	flag.Int64Var(&cfg.spreadBPS, "spread-bps", 100, "distance from replayed trade price in basis points")
	flag.Int64Var(&cfg.sizeMultiplier, "size-multiplier", 1000, "multiplier applied to Binance trade quantity")
	flag.Int64Var(&cfg.userID, "user-id", 0, "single seeded user override")
	userIDs := flag.String("user-ids", "7,8,666", "comma-separated seeded users assigned to workers")
	flag.StringVar(&cfg.metricsAddr, "metrics-addr", "127.0.0.1:39091", "OpenTelemetry/Prometheus listener")
	flag.StringVar(&cfg.runDir, "run-dir", "", "run artifact directory; defaults to a timestamped directory")
	flag.DurationVar(&cfg.statusEvery, "status-interval", 30*time.Second, "status sample interval")
	flag.DurationVar(&cfg.reconnectWait, "reconnect-wait", 100*time.Millisecond, "UDS reconnect delay after an error")
	flag.DurationVar(&cfg.requestTimeout, "request-timeout", 15*time.Second, "per-command UDS response timeout")
	flag.Parse()

	if cfg.duration <= 0 || cfg.orderRate <= 0 || cfg.workers <= 0 || cfg.maxOutstanding <= 0 ||
		cfg.spreadBPS <= 0 || cfg.sizeMultiplier <= 0 || cfg.statusEvery <= 0 || cfg.reconnectWait <= 0 || cfg.requestTimeout <= 0 {
		fatalf("duration, order-rate, workers, max-outstanding, spread-bps, size-multiplier, status-interval, reconnect-wait, and request-timeout must be positive")
	}
	if cfg.mode != "maker-taker" && cfg.mode != "churn" {
		fatalf("mode must be maker-taker or churn")
	}
	if cfg.orderRate > 100_000 {
		fatalf("order-rate above 100000 is not supported")
	}
	if cfg.workers > cfg.orderRate {
		fatalf("workers must not exceed order-rate")
	}
	if cfg.workers > cfg.maxOutstanding {
		fatalf("workers must not exceed max-outstanding")
	}
	if cfg.userID > 0 {
		cfg.userIDs = []int64{cfg.userID}
	} else {
		parsed, err := parseUserIDs(*userIDs)
		if err != nil {
			fatalf("parse user-ids: %v", err)
		}
		cfg.userIDs = parsed
	}
	if cfg.runDir == "" {
		cfg.runDir = filepath.Join(
			"/var/lib/crypto-exchange/soak/runs",
			time.Now().UTC().Format("20060102T150405Z"),
		)
	}
	if err := os.MkdirAll(cfg.runDir, 0o750); err != nil {
		fatalf("create run directory: %v", err)
	}
	if err := pointCurrentRun(cfg.runDir); err != nil {
		fatalf("update current run link: %v", err)
	}

	logFile, err := os.OpenFile(filepath.Join(cfg.runDir, "soak.log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o640)
	if err != nil {
		fatalf("open soak log: %v", err)
	}
	defer logFile.Close()
	logrus.SetOutput(io.MultiWriter(os.Stdout, logFile))
	logrus.SetFormatter(&logrus.JSONFormatter{TimestampFormat: time.RFC3339Nano})
	logrus.WithFields(logrus.Fields{
		"source":          cfg.source,
		"socket":          cfg.socket,
		"market":          cfg.market,
		"mode":            cfg.mode,
		"duration":        cfg.duration.String(),
		"order_rate":      cfg.orderRate,
		"workers":         cfg.workers,
		"max_outstanding": cfg.maxOutstanding,
		"size_multiplier": cfg.sizeMultiplier,
		"user_ids":        cfg.userIDs,
		"request_timeout": cfg.requestTimeout.String(),
		"run_dir":         cfg.runDir,
	}).Info("starting exchange soak")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	runCtx, cancel := context.WithTimeout(ctx, cfg.duration)
	defer cancel()

	provider, err := observability.Setup(runCtx, observability.Config{
		ServiceName:    "crypto-exchange-soak",
		ServiceVersion: os.Getenv("BUILD_VERSION"),
		MetricsAddr:    cfg.metricsAddr,
		PprofEnabled:   true,
	})
	if err != nil {
		fatalf("initialize telemetry: %v", err)
	}
	defer func() {
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutdownCancel()
		_ = provider.Shutdown(shutdownCtx)
	}()

	state := newRunState(cfg)
	state.onProgress = provider.MarkProgress
	metrics, err := newSoakMetrics(provider, state)
	if err != nil {
		fatalf("initialize soak metrics: %v", err)
	}
	provider.SetChecks(
		func() error { return nil },
		state.ready,
	)

	writer := newStatusWriter(cfg.runDir, cfg.statusEvery, state, metrics)
	writer.start()
	defer writer.stop()

	result := run(runCtx, cfg, state, metrics)
	writer.stop()
	writer.writeFinal()
	writeHeapProfile(filepath.Join(cfg.runDir, "heap-final.pprof"))
	writeSummary(filepath.Join(cfg.runDir, "summary.json"), cfg, state, result)
	if result.err != nil {
		logrus.WithError(result.err).Error("soak stopped with error")
		os.Exit(1)
	}
	logrus.WithFields(logrus.Fields{
		"operations":  state.operations.Load(),
		"placements":  state.placements.Load(),
		"cancels":     state.cancels.Load(),
		"errors":      state.errors.Load(),
		"source_rows": state.sourceRows.Load(),
	}).Info("soak complete")
}

type runResult struct {
	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at"`
	Reason     string    `json:"reason"`
	Err        string    `json:"error,omitempty"`
	err        error
}

func run(ctx context.Context, cfg config, state *runState, metrics *soakMetrics) runResult {
	result := runResult{StartedAt: time.Now().UTC()}
	orderIDs, err := engine.NewOrderIDSequencer(engine.MaxOrderIDNodeID)
	if err != nil {
		result.err = err
		result.Err = err.Error()
		result.FinishedAt = time.Now().UTC()
		result.Reason = "order-id-init-failed"
		return result
	}

	workerCtx, cancelWorkers := context.WithCancel(ctx)
	defer cancelWorkers()
	errCh := make(chan error, cfg.workers)
	var workers sync.WaitGroup
	for worker := 0; worker < cfg.workers; worker++ {
		worker := worker
		workers.Add(1)
		go func() {
			defer workers.Done()
			if err := runWorker(workerCtx, cfg, worker, orderIDs, state, metrics); err != nil {
				select {
				case errCh <- err:
				default:
				}
			}
		}()
	}
	done := make(chan struct{})
	go func() {
		workers.Wait()
		close(done)
	}()

	select {
	case <-ctx.Done():
		cancelWorkers()
		<-done
		result.FinishedAt = time.Now().UTC()
		result.Reason = contextReason(ctx)
		if !errors.Is(ctx.Err(), context.DeadlineExceeded) && !errors.Is(ctx.Err(), context.Canceled) {
			result.err = ctx.Err()
			result.Err = ctx.Err().Error()
		}
	case err := <-errCh:
		cancelWorkers()
		<-done
		result.FinishedAt = time.Now().UTC()
		result.Reason = "worker-failed"
		result.err = err
		result.Err = err.Error()
	case <-done:
		result.FinishedAt = time.Now().UTC()
		if ctx.Err() == nil {
			result.Reason = "workers-stopped"
			result.err = errors.New("all soak workers stopped before the duration elapsed")
			result.Err = result.err.Error()
		}
	}
	return result
}

func runWorker(
	ctx context.Context,
	cfg config,
	worker int,
	orderIDs *engine.OrderIDSequencer,
	state *runState,
	metrics *soakMetrics,
) error {
	reader, err := binance.Open(cfg.source)
	if err != nil {
		return fmt.Errorf("worker %d open source: %w", worker, err)
	}
	defer reader.Close()

	client := &ingest.Client{Path: cfg.socket}
	defer client.Close()
	rate := cfg.orderRate / cfg.workers
	if worker < cfg.orderRate%cfg.workers {
		rate++
	}
	maxOutstanding := cfg.maxOutstanding / cfg.workers
	if worker < cfg.maxOutstanding%cfg.workers {
		maxOutstanding++
	}
	if maxOutstanding < 1 {
		maxOutstanding = 1
	}
	interval := time.Duration(float64(time.Second) / float64(rate))
	if interval < time.Microsecond {
		interval = time.Microsecond
	}
	phaseDelay := time.Duration(worker) * interval / time.Duration(cfg.workers)
	if phaseDelay > 0 && !sleepContext(ctx, phaseDelay) {
		return nil
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	userID := cfg.userIDs[worker%len(cfg.userIDs)]
	work := &trafficGenerator{
		client:         client,
		orderIDs:       orderIDs,
		market:         cfg.market,
		mode:           cfg.mode,
		userID:         userID,
		maxOutstanding: maxOutstanding,
		spreadBPS:      cfg.spreadBPS,
		sizeMultiplier: cfg.sizeMultiplier,
		requestTimeout: cfg.requestTimeout,
		outstanding:    make([]liveOrder, 0, maxOutstanding+1),
	}
	logrus.WithFields(logrus.Fields{
		"worker":          worker,
		"rate":            rate,
		"max_outstanding": maxOutstanding,
		"user_id":         userID,
	}).Info("soak worker started")

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}

		trade, err := reader.Next()
		if errors.Is(err, io.EOF) {
			if err := reader.Close(); err != nil {
				logrus.WithError(err).WithField("worker", worker).Warn("close exhausted Binance reader")
			}
			reader, err = binance.Open(cfg.source)
			if err != nil {
				state.recordError("source-reopen", err)
				metrics.recordError(ctx, "source", err)
				if !sleepContext(ctx, cfg.reconnectWait) {
					return nil
				}
				continue
			}
			state.sourceLoops.Add(1)
			logrus.WithField("worker", worker).Info("restarted Binance source at beginning")
			continue
		}
		if err != nil {
			state.recordError("source-read", err)
			metrics.recordError(ctx, "source", err)
			return fmt.Errorf("worker %d read source: %w", worker, err)
		}

		state.sourceRows.Add(1)
		state.priceTicks.Store(int64(trade.Price))
		if err := work.step(ctx, trade, state, metrics); err != nil {
			state.recordError("workload", err)
			metrics.recordError(ctx, "workload", err)
			if ambiguousAppendError(err) {
				continue
			}
			if !sleepContext(ctx, cfg.reconnectWait) {
				return nil
			}
		}
	}
}

type liveOrder struct {
	id     engine.OrderID
	userID int64
}

type trafficGenerator struct {
	client         *ingest.Client
	orderIDs       *engine.OrderIDSequencer
	market         string
	mode           string
	userID         int64
	maxOutstanding int
	spreadBPS      int64
	sizeMultiplier int64
	requestTimeout time.Duration
	sequence       uint64
	outstanding    []liveOrder
	encodeBuffer   []byte
}

func (g *trafficGenerator) step(
	ctx context.Context,
	trade binance.Trade,
	state *runState,
	metrics *soakMetrics,
) error {
	if g.mode == "maker-taker" {
		return g.matchStep(ctx, trade, state, metrics)
	}
	g.sequence++
	if len(g.outstanding) >= g.maxOutstanding {
		order := g.outstanding[0]
		if err := g.cancel(ctx, order, state, metrics); err != nil {
			if permanentOrderError(err) {
				g.outstanding = g.outstanding[1:]
				state.liveOrders.Add(-1)
				logrus.WithError(err).WithField("order_id", order.id.String()).Warn("discard missing synthetic order")
			}
			return err
		}
		g.outstanding = g.outstanding[1:]
		state.liveOrders.Add(-1)
	}

	orderID, err := g.orderIDs.NextOrderID()
	if err != nil {
		return err
	}
	bid := g.sequence%2 == 1
	offset := engine.PriceTicks(int64(trade.Price) * g.spreadBPS / 10_000)
	price := trade.Price - offset
	if !bid {
		price = trade.Price + offset
	}
	cmd := command.Command{
		Kind:         command.KindPlaceLimit,
		Market:       g.market,
		OrderID:      orderID,
		UserID:       g.userID,
		Size:         engine.QtyLots(100_000_000),
		Price:        price,
		Bid:          bid,
		Timestamp:    time.Now().UnixNano(),
		QuantityUnit: engine.QuantityUnitBase,
		TimeInForce:  engine.TimeInForceGTC,
		PriceScale:   8,
		QtyScale:     8,
		QuoteScale:   6,
		ScaleVersion: 1,
	}
	started := time.Now()
	index, err := g.append(ctx, cmd)
	elapsed := time.Since(started)
	state.recordLatency(elapsed)
	metrics.operations.Add(ctx, 1)
	metrics.recordLatency(ctx, "place", elapsed)
	state.operations.Add(1)
	if err != nil {
		if ambiguousAppendError(err) {
			g.outstanding = append(g.outstanding, liveOrder{id: orderID, userID: g.userID})
			state.liveOrders.Add(1)
			logrus.WithError(err).WithField("order_id", orderID.String()).Warn("synthetic order outcome is ambiguous; retained for cancellation")
		}
		return err
	}
	state.placements.Add(1)
	state.observeWALIndex(index)
	state.liveOrders.Add(1)
	state.markProgress()
	g.outstanding = append(g.outstanding, liveOrder{id: orderID, userID: g.userID})
	return nil
}

func (g *trafficGenerator) matchStep(
	ctx context.Context,
	trade binance.Trade,
	state *runState,
	metrics *soakMetrics,
) error {
	g.sequence++
	if len(g.outstanding) >= g.maxOutstanding {
		order := g.outstanding[0]
		err := g.cancel(ctx, order, state, metrics)
		if err != nil && !permanentOrderError(err) {
			return err
		}
		g.outstanding = g.outstanding[1:]
		state.liveOrders.Add(-1)
	}
	makerID, err := g.orderIDs.NextOrderID()
	if err != nil {
		return err
	}
	takerID, err := g.orderIDs.NextOrderID()
	if err != nil {
		return err
	}

	size := engine.QtyLots(int64(trade.Quantity) * g.sizeMultiplier)
	if size < 1 {
		size = 1
	}
	if size > engine.QtyLots(1_000_000_000) {
		size = 1_000_000_000
	}
	aggressorBid := g.sequence%2 == 1
	offset := engine.PriceTicks(1_000_000)
	makerPrice := trade.Price - offset
	if !aggressorBid {
		makerPrice = trade.Price + offset
	}
	maker := command.Command{
		Kind:         command.KindPlaceLimit,
		Market:       g.market,
		OrderID:      makerID,
		UserID:       g.userID,
		Size:         size,
		Price:        makerPrice,
		Bid:          !aggressorBid,
		Timestamp:    time.Now().UnixNano(),
		QuantityUnit: engine.QuantityUnitBase,
		TimeInForce:  engine.TimeInForceGTC,
		PriceScale:   8,
		QtyScale:     8,
		QuoteScale:   6,
		ScaleVersion: 1,
	}
	if _, err := g.submitMatchCommand(ctx, maker, "maker", state, metrics); err != nil {
		return err
	}
	g.outstanding = append(g.outstanding, liveOrder{id: makerID, userID: g.userID})
	state.liveOrders.Add(1)

	taker := command.Command{
		Kind:         command.KindPlaceLimit,
		Market:       g.market,
		OrderID:      takerID,
		UserID:       g.userID,
		Size:         size,
		Price:        makerPrice,
		Bid:          aggressorBid,
		Timestamp:    time.Now().UnixNano(),
		QuantityUnit: engine.QuantityUnitBase,
		TimeInForce:  engine.TimeInForceIOC,
		PriceScale:   8,
		QtyScale:     8,
		QuoteScale:   6,
		ScaleVersion: 1,
	}
	if _, err := g.submitMatchCommand(ctx, taker, "taker", state, metrics); err != nil {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, _ = g.append(cleanupCtx, command.Command{
			Kind:      command.KindCancel,
			Market:    g.market,
			OrderID:   makerID,
			UserID:    g.userID,
			Timestamp: time.Now().UnixNano(),
		})
		return err
	}
	return nil
}

func (g *trafficGenerator) submitMatchCommand(
	ctx context.Context,
	cmd command.Command,
	operation string,
	state *runState,
	metrics *soakMetrics,
) (uint64, error) {
	started := time.Now()
	index, err := g.append(ctx, cmd)
	elapsed := time.Since(started)
	state.recordLatency(elapsed)
	metrics.operations.Add(ctx, 1)
	metrics.recordLatency(ctx, operation, elapsed)
	state.operations.Add(1)
	if err != nil {
		return index, err
	}
	state.placements.Add(1)
	state.observeWALIndex(index)
	state.markProgress()
	return index, nil
}

func (g *trafficGenerator) cancel(
	ctx context.Context,
	order liveOrder,
	state *runState,
	metrics *soakMetrics,
) error {
	cmd := command.Command{
		Kind:      command.KindCancel,
		Market:    g.market,
		OrderID:   order.id,
		UserID:    order.userID,
		Timestamp: time.Now().UnixNano(),
	}
	started := time.Now()
	index, err := g.append(ctx, cmd)
	elapsed := time.Since(started)
	state.recordLatency(elapsed)
	metrics.operations.Add(ctx, 1)
	metrics.recordLatency(ctx, "cancel", elapsed)
	state.operations.Add(1)
	if err != nil {
		return err
	}
	state.cancels.Add(1)
	state.observeWALIndex(index)
	state.markProgress()
	return nil
}

func (g *trafficGenerator) append(ctx context.Context, cmd command.Command) (uint64, error) {
	var err error
	g.encodeBuffer, err = command.AppendEncode(g.encodeBuffer[:0], cmd)
	if err != nil {
		return 0, err
	}
	opCtx, cancel := context.WithTimeout(ctx, g.requestTimeout)
	defer cancel()
	return g.client.Append(opCtx, g.encodeBuffer)
}

func parseUserIDs(value string) ([]int64, error) {
	parts := strings.Split(value, ",")
	users := make([]int64, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if strings.Contains(part, "-") {
			bounds := strings.SplitN(part, "-", 2)
			start, startErr := strconv.ParseInt(strings.TrimSpace(bounds[0]), 10, 64)
			end, endErr := strconv.ParseInt(strings.TrimSpace(bounds[1]), 10, 64)
			if startErr != nil || endErr != nil || start <= 0 || end < start || end-start > 100_000 {
				return nil, fmt.Errorf("invalid user ID range %q", part)
			}
			for id := start; id <= end; id++ {
				users = append(users, id)
			}
			continue
		}
		parsed, err := strconv.ParseInt(part, 10, 64)
		if err != nil || parsed <= 0 {
			return nil, fmt.Errorf("invalid user ID %q", part)
		}
		users = append(users, parsed)
	}
	if len(users) == 0 {
		return nil, errors.New("at least one user ID is required")
	}
	return users, nil
}

func sleepContext(ctx context.Context, duration time.Duration) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func ambiguousAppendError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, io.EOF) || os.IsTimeout(err) {
		return true
	}
	text := strings.ToLower(err.Error())
	return strings.Contains(text, "i/o timeout") ||
		strings.Contains(text, "connection reset") ||
		strings.Contains(text, "broken pipe") ||
		strings.Contains(text, "connection aborted")
}

func permanentOrderError(err error) bool {
	return strings.Contains(strings.ToLower(err.Error()), "order not found")
}

type runState struct {
	startedAt    time.Time
	source       string
	market       string
	orderRate    int
	workers      int
	operations   atomic.Uint64
	placements   atomic.Uint64
	cancels      atomic.Uint64
	errors       atomic.Uint64
	reconnects   atomic.Uint64
	sourceRows   atomic.Uint64
	sourceLoops  atomic.Uint64
	lastWALIndex atomic.Uint64
	lastProgress atomic.Int64
	liveOrders   atomic.Int64
	priceTicks   atomic.Int64

	errorMu     sync.Mutex
	lastError   string
	lastErrorAt time.Time

	latencyMu sync.Mutex
	latencies []time.Duration
	latencyAt int

	onProgress func()
}

func newRunState(cfg config) *runState {
	state := &runState{
		startedAt: time.Now().UTC(),
		source:    cfg.source,
		market:    cfg.market,
		orderRate: cfg.orderRate,
		workers:   cfg.workers,
		latencies: make([]time.Duration, 4096),
	}
	state.markProgress()
	return state
}

func (s *runState) markProgress() {
	s.lastProgress.Store(time.Now().Unix())
	if s.onProgress != nil {
		s.onProgress()
	}
}

func (s *runState) observeWALIndex(index uint64) {
	for {
		current := s.lastWALIndex.Load()
		if index <= current || s.lastWALIndex.CompareAndSwap(current, index) {
			return
		}
	}
}

func (s *runState) recordError(operation string, err error) {
	if err == nil {
		return
	}
	s.errors.Add(1)
	s.errorMu.Lock()
	s.lastError = operation + ": " + err.Error()
	s.lastErrorAt = time.Now().UTC()
	s.errorMu.Unlock()
}

func (s *runState) recordLatency(value time.Duration) {
	s.latencyMu.Lock()
	s.latencies[s.latencyAt%len(s.latencies)] = value
	s.latencyAt++
	s.latencyMu.Unlock()
}

func (s *runState) ready() error {
	last := s.lastProgress.Load()
	if last == 0 {
		return errors.New("soak has not made progress")
	}
	if age := time.Since(time.Unix(last, 0)); age > 30*time.Second {
		return fmt.Errorf("soak has not progressed for %s", age.Round(time.Second))
	}
	return nil
}

func (s *runState) latencySnapshot() []time.Duration {
	s.latencyMu.Lock()
	defer s.latencyMu.Unlock()
	limit := s.latencyAt
	if limit > len(s.latencies) {
		limit = len(s.latencies)
	}
	values := make([]time.Duration, limit)
	copy(values, s.latencies[:limit])
	return values
}

type soakMetrics struct {
	operations metric.Int64Counter
	errors     metric.Int64Counter
	latency    metric.Float64Histogram
	sourceRows metric.Int64ObservableGauge
	walIndex   metric.Int64ObservableGauge
	liveOrders metric.Int64ObservableGauge
	price      metric.Float64ObservableGauge
}

func newSoakMetrics(provider *observability.Provider, state *runState) (*soakMetrics, error) {
	meter := provider.Meter()
	operations, err := meter.Int64Counter(
		"crypto.exchange.soak.operations",
		metric.WithDescription("Synthetic operations submitted to the exchange ingress."),
	)
	if err != nil {
		return nil, err
	}
	errorsCounter, err := meter.Int64Counter(
		"crypto.exchange.soak.errors",
		metric.WithDescription("Soak workload errors."),
	)
	if err != nil {
		return nil, err
	}
	latency, err := meter.Float64Histogram(
		"crypto.exchange.soak.operation.duration",
		metric.WithUnit("ms"),
		metric.WithDescription("UDS submission completion latency."),
	)
	if err != nil {
		return nil, err
	}
	sourceRows, err := meter.Int64ObservableGauge(
		"crypto.exchange.soak.source.row",
		metric.WithDescription("Last consumed Binance source row."),
	)
	if err != nil {
		return nil, err
	}
	walIndex, err := meter.Int64ObservableGauge(
		"crypto.exchange.soak.wal.index",
		metric.WithDescription("Last WAL index acknowledged to the soak workload."),
	)
	if err != nil {
		return nil, err
	}
	liveOrders, err := meter.Int64ObservableGauge(
		"crypto.exchange.soak.live.orders",
		metric.WithDescription("Synthetic orders currently expected to rest on the book."),
	)
	if err != nil {
		return nil, err
	}
	price, err := meter.Float64ObservableGauge(
		"crypto.exchange.soak.replayed.price",
		metric.WithDescription("Latest replayed Binance trade price."),
	)
	if err != nil {
		return nil, err
	}
	metrics := &soakMetrics{
		operations: operations,
		errors:     errorsCounter,
		latency:    latency,
		sourceRows: sourceRows,
		walIndex:   walIndex,
		liveOrders: liveOrders,
		price:      price,
	}
	_, err = meter.RegisterCallback(
		func(ctx context.Context, observer metric.Observer) error {
			observer.ObserveInt64(sourceRows, int64(state.sourceRows.Load()))
			observer.ObserveInt64(walIndex, int64(state.lastWALIndex.Load()))
			observer.ObserveInt64(liveOrders, state.liveOrders.Load())
			observer.ObserveFloat64(price, float64(state.priceTicks.Load())/100_000_000)
			return nil
		},
		sourceRows,
		walIndex,
		liveOrders,
		price,
	)
	if err != nil {
		return nil, err
	}
	return metrics, nil
}

func (m *soakMetrics) recordLatency(ctx context.Context, operation string, value time.Duration) {
	m.latency.Record(
		ctx,
		float64(value)/float64(time.Millisecond),
		metric.WithAttributes(attribute.String("operation", operation)),
	)
}

func (m *soakMetrics) recordError(ctx context.Context, operation string, err error) {
	m.errors.Add(
		ctx,
		1,
		metric.WithAttributes(
			attribute.String("operation", operation),
			attribute.String("reason", errorReason(err)),
		),
	)
}

func errorReason(err error) string {
	text := strings.ToLower(err.Error())
	switch {
	case strings.Contains(text, "order not found"):
		return "order-not-found"
	case strings.Contains(text, "overloaded"):
		return "overloaded"
	case strings.Contains(text, "dial") || strings.Contains(text, "connect"):
		return "connection"
	case strings.Contains(text, "timeout") || strings.Contains(text, "deadline"):
		return "timeout"
	default:
		return "other"
	}
}

type statusWriter struct {
	runDir  string
	every   time.Duration
	state   *runState
	metrics *soakMetrics

	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
	once   sync.Once
}

func newStatusWriter(runDir string, every time.Duration, state *runState, metrics *soakMetrics) *statusWriter {
	ctx, cancel := context.WithCancel(context.Background())
	return &statusWriter{
		runDir:  runDir,
		every:   every,
		state:   state,
		metrics: metrics,
		ctx:     ctx,
		cancel:  cancel,
		done:    make(chan struct{}),
	}
}

func (w *statusWriter) start() {
	go func() {
		defer close(w.done)
		ticker := time.NewTicker(w.every)
		defer ticker.Stop()
		w.writeSample()
		for {
			select {
			case <-ticker.C:
				w.writeSample()
			case <-w.ctx.Done():
				return
			}
		}
	}()
}

func (w *statusWriter) stop() {
	w.once.Do(w.cancel)
	<-w.done
}

func (w *statusWriter) writeSample() {
	sample := captureStatus(w.state, w.metrics)
	appendJSONLine(filepath.Join(w.runDir, "samples.jsonl"), sample)
	writeJSONAtomic(filepath.Join(w.runDir, "status.json"), sample)
	logrus.WithFields(logrus.Fields{
		"operations":     sample.Operations,
		"errors":         sample.Errors,
		"heap_inuse_mb":  sample.HeapInuseBytes / 1024 / 1024,
		"rss_kb":         sample.RSSKB,
		"latency_p99_ms": sample.LatencyP99MS,
	}).Info("soak status")
}

func (w *statusWriter) writeFinal() {
	sample := captureStatus(w.state, w.metrics)
	appendJSONLine(filepath.Join(w.runDir, "samples.jsonl"), sample)
	writeJSONAtomic(filepath.Join(w.runDir, "status.json"), sample)
}

type statusSample struct {
	Timestamp          time.Time `json:"timestamp"`
	UptimeSeconds      float64   `json:"uptime_seconds"`
	Source             string    `json:"source"`
	Market             string    `json:"market"`
	OrderRate          int       `json:"configured_order_rate"`
	Workers            int       `json:"workers"`
	SourceRows         uint64    `json:"source_rows"`
	SourceLoops        uint64    `json:"source_loops"`
	Operations         uint64    `json:"operations"`
	Placements         uint64    `json:"placements"`
	Cancels            uint64    `json:"cancels"`
	Errors             uint64    `json:"errors"`
	LastError          string    `json:"last_error,omitempty"`
	LastErrorAt        time.Time `json:"last_error_at,omitempty"`
	LastWALIndex       uint64    `json:"last_wal_index"`
	LiveOrders         int64     `json:"live_orders"`
	LastProgress       time.Time `json:"last_progress"`
	ReplayedPrice      string    `json:"replayed_price"`
	ReplayedPriceTicks string    `json:"replayed_price_ticks"`
	LatencyP50MS       float64   `json:"latency_p50_ms"`
	LatencyP99MS       float64   `json:"latency_p99_ms"`
	LatencyMaxMS       float64   `json:"latency_max_ms"`
	GoVersion          string    `json:"go_version"`
	Goroutines         int       `json:"goroutines"`
	HeapAllocBytes     uint64    `json:"heap_alloc_bytes"`
	HeapInuseBytes     uint64    `json:"heap_inuse_bytes"`
	HeapSysBytes       uint64    `json:"heap_sys_bytes"`
	HeapObjects        uint64    `json:"heap_objects"`
	StackInuseBytes    uint64    `json:"stack_inuse_bytes"`
	GCCount            uint32    `json:"gc_count"`
	GCPauseTotalNS     int64     `json:"gc_pause_total_ns"`
	GCLastPauseNS      int64     `json:"gc_last_pause_ns"`
	RSSKB              int64     `json:"rss_kb"`
	VMSizeKB           int64     `json:"vm_size_kb"`
	Threads            int       `json:"threads"`
	OpenFDs            int       `json:"open_fds"`
	Load1              float64   `json:"load_1"`
	Load5              float64   `json:"load_5"`
	Load15             float64   `json:"load_15"`
}

func captureStatus(state *runState, metrics *soakMetrics) statusSample {
	now := time.Now().UTC()
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	latencies := state.latencySnapshot()
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	var maxLatency time.Duration
	if len(latencies) > 0 {
		maxLatency = latencies[len(latencies)-1]
	}
	load1, load5, load15 := readLoadAverage()
	process := readProcessStatus()

	state.errorMu.Lock()
	lastError := state.lastError
	lastErrorAt := state.lastErrorAt
	state.errorMu.Unlock()

	return statusSample{
		Timestamp:          now,
		UptimeSeconds:      now.Sub(state.startedAt).Seconds(),
		Source:             state.source,
		Market:             state.market,
		OrderRate:          state.orderRate,
		Workers:            state.workers,
		SourceRows:         state.sourceRows.Load(),
		SourceLoops:        state.sourceLoops.Load(),
		Operations:         state.operations.Load(),
		Placements:         state.placements.Load(),
		Cancels:            state.cancels.Load(),
		Errors:             state.errors.Load(),
		LastError:          lastError,
		LastErrorAt:        lastErrorAt,
		LastWALIndex:       state.lastWALIndex.Load(),
		LiveOrders:         state.liveOrders.Load(),
		LastProgress:       time.Unix(state.lastProgress.Load(), 0).UTC(),
		ReplayedPrice:      fixedpoint.FormatInt64(state.priceTicks.Load(), 8),
		ReplayedPriceTicks: strconv.FormatInt(state.priceTicks.Load(), 10),
		LatencyP50MS:       percentileMS(latencies, 0.50),
		LatencyP99MS:       percentileMS(latencies, 0.99),
		LatencyMaxMS:       float64(maxLatency) / float64(time.Millisecond),
		GoVersion:          runtime.Version(),
		Goroutines:         runtime.NumGoroutine(),
		HeapAllocBytes:     mem.HeapAlloc,
		HeapInuseBytes:     mem.HeapInuse,
		HeapSysBytes:       mem.HeapSys,
		HeapObjects:        mem.HeapObjects,
		StackInuseBytes:    mem.StackInuse,
		GCCount:            mem.NumGC,
		GCPauseTotalNS:     int64(mem.PauseTotalNs),
		GCLastPauseNS:      int64(mem.PauseNs[(mem.NumGC+255)%256]),
		RSSKB:              process.rssKB,
		VMSizeKB:           process.vmSizeKB,
		Threads:            process.threads,
		OpenFDs:            countOpenFDs(),
		Load1:              load1,
		Load5:              load5,
		Load15:             load15,
	}
}

func percentileMS(values []time.Duration, percentile float64) float64 {
	if len(values) == 0 {
		return 0
	}
	index := int(float64(len(values)-1) * percentile)
	return float64(values[index]) / float64(time.Millisecond)
}

type processStatus struct {
	rssKB    int64
	vmSizeKB int64
	threads  int
}

func readProcessStatus() processStatus {
	content, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return processStatus{}
	}
	var status processStatus
	for _, line := range strings.Split(string(content), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		value, _ := strconv.ParseInt(fields[1], 10, 64)
		switch fields[0] {
		case "VmRSS:":
			status.rssKB = value
		case "VmSize:":
			status.vmSizeKB = value
		case "Threads:":
			status.threads = int(value)
		}
	}
	return status
}

func countOpenFDs() int {
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return 0
	}
	return len(entries)
}

func readLoadAverage() (float64, float64, float64) {
	content, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		return 0, 0, 0
	}
	fields := strings.Fields(string(content))
	if len(fields) < 3 {
		return 0, 0, 0
	}
	one, _ := strconv.ParseFloat(fields[0], 64)
	five, _ := strconv.ParseFloat(fields[1], 64)
	fifteen, _ := strconv.ParseFloat(fields[2], 64)
	return one, five, fifteen
}

func appendJSONLine(path string, value any) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o640)
	if err != nil {
		logrus.WithError(err).Error("open soak sample file")
		return
	}
	defer file.Close()
	encoder := json.NewEncoder(file)
	if err := encoder.Encode(value); err != nil {
		logrus.WithError(err).Error("write soak sample")
	}
}

func writeJSONAtomic(path string, value any) {
	temp := path + ".tmp"
	file, err := os.Create(temp)
	if err != nil {
		logrus.WithError(err).Error("create JSON status file")
		return
	}
	encoder := json.NewEncoder(file)
	encoder.SetIndent("", "  ")
	encodeErr := encoder.Encode(value)
	closeErr := file.Close()
	if encodeErr != nil || closeErr != nil {
		logrus.WithError(errors.Join(encodeErr, closeErr)).Error("write JSON status file")
		return
	}
	if err := os.Rename(temp, path); err != nil {
		logrus.WithError(err).Error("replace JSON status file")
	}
}

func writeSummary(path string, cfg config, state *runState, result runResult) {
	sample := captureStatus(state, &soakMetrics{})
	summary := map[string]any{
		"config": map[string]any{
			"source":          cfg.source,
			"socket":          cfg.socket,
			"market":          cfg.market,
			"mode":            cfg.mode,
			"duration":        cfg.duration.String(),
			"order_rate":      cfg.orderRate,
			"workers":         cfg.workers,
			"max_outstanding": cfg.maxOutstanding,
			"spread_bps":      cfg.spreadBPS,
			"size_multiplier": cfg.sizeMultiplier,
			"user_ids":        cfg.userIDs,
			"metrics_addr":    cfg.metricsAddr,
			"run_dir":         cfg.runDir,
			"status_interval": cfg.statusEvery.String(),
			"reconnect_wait":  cfg.reconnectWait.String(),
			"request_timeout": cfg.requestTimeout.String(),
		},
		"result":  result,
		"final":   sample,
		"success": result.err == nil && state.errors.Load() == 0 && state.placements.Load() > 0,
	}
	writeJSONAtomic(path, summary)
}

func writeHeapProfile(path string) {
	file, err := os.Create(path)
	if err != nil {
		logrus.WithError(err).Warn("create final heap profile")
		return
	}
	if err := pprof.WriteHeapProfile(file); err != nil {
		logrus.WithError(err).Warn("write final heap profile")
	}
	if err := file.Close(); err != nil {
		logrus.WithError(err).Warn("close final heap profile")
	}
}

func pointCurrentRun(runDir string) error {
	parent := filepath.Dir(runDir)
	stateRoot := parent
	if filepath.Base(parent) == "runs" {
		stateRoot = filepath.Dir(parent)
	}
	current := filepath.Join(stateRoot, "current")
	temp := filepath.Join(stateRoot, ".current-"+strconv.FormatInt(time.Now().UnixNano(), 10))
	if err := os.Symlink(runDir, temp); err != nil {
		return err
	}
	if err := os.Rename(temp, current); err != nil {
		_ = os.Remove(temp)
		return err
	}
	return nil
}

func contextReason(ctx context.Context) string {
	switch {
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		return "duration-complete"
	case errors.Is(ctx.Err(), context.Canceled):
		return "signal"
	default:
		return "stopped"
	}
}

func fatalf(format string, args ...any) {
	logrus.Errorf(format, args...)
	os.Exit(1)
}
