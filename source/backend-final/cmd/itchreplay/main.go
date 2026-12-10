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
	"runtime/pprof"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/marketmodel"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/observability"
	itchreplay "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/replay/itch"
	itchpartition "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/replay/partition"
	"github.com/sirupsen/logrus"
)

const defaultSource = "/var/lib/crypto-exchange/market-data/nasdaq/itch/2025-11-28/S112825-v50.txt.gz"

type config struct {
	source                  string
	socket                  string
	quote                   string
	markets                 []string
	marketsFile             string
	partitionPlanPath       string
	partitionPlan           *itchpartition.Plan
	partitionByLocate       map[uint16]int
	marketPeakByLocate      map[uint16]int64
	prepartitionDir         string
	pinCPUs                 bool
	cpuIDs                  []int
	marketByStock           map[string]string
	marketByName            map[string]struct{}
	symbols                 map[string]struct{}
	allSymbols              bool
	speed                   float64
	duration                time.Duration
	workers                 int
	workerPoolCapacity      int64
	workerPoolBurst         int
	queueDepth              int
	batchSize               int
	maxBatchCommands        int
	batchDelay              time.Duration
	maxInflightCommands     int64
	adaptiveRate            bool
	initialCommandRate      float64
	minCommandRate          float64
	maxCommandRate          float64
	rateIncrease            float64
	rateDecrease            float64
	rateAdjustInterval      time.Duration
	overloadBackoffMin      time.Duration
	overloadBackoffMax      time.Duration
	maxOutstanding          int
	maxOutstandingPerWorker int
	maxOutstandingPerMarket int
	maxOutstandingUltraHot  int
	maxOutstandingActive    int
	maxOutstandingNormal    int
	maxOutstandingCold      int
	ultraHotPeakMessages    int64
	activeMarketPeak        int64
	normalMarketPeak        int64
	maxSharesPerOrder       int64
	sizeMultiplier          int64
	userIDs                 []int64
	loop                    bool
	metricsAddr             string
	runDir                  string
	stateRoot               string
	statusEvery             time.Duration
	requestTimeout          time.Duration
	cleanupOnExit           bool
}

type replayResult struct {
	FinishedAt time.Time
	Reason     string
	Err        string
}

func main() {
	cfg, err := parseConfig()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(64)
	}
	if err := run(cfg); err != nil {
		logrus.WithError(err).Error("NASDAQ ITCH replay stopped")
		os.Exit(1)
	}
}

func parseConfig() (config, error) {
	var (
		cfg        config
		marketsRaw string
		symbolsRaw string
		userIDsRaw string
	)
	flag.StringVar(&cfg.source, "source", defaultSource, "Nasdaq TotalView-ITCH gzip or plain source")
	flag.StringVar(&cfg.socket, "socket", "/var/lib/crypto-exchange/nasdaq-multisymbol-soak/ingest.sock", "exchange UDS ingress socket")
	flag.StringVar(&marketsRaw, "markets", "", "comma-separated exchange markets; empty derives from symbols")
	flag.StringVar(&cfg.marketsFile, "markets-file", "", "newline-separated exchange market list")
	flag.StringVar(&cfg.partitionPlanPath, "partition-plan", "", "static weighted stock partition plan JSON")
	flag.StringVar(&cfg.prepartitionDir, "prepartition-dir", "", "directory containing one ordered ITCH file per partition")
	flag.BoolVar(&cfg.pinCPUs, "pin-cpus", true, "pin each replay partition to its assigned CPU")
	flag.StringVar(&symbolsRaw, "symbols", "", "optional comma-separated Nasdaq stock symbols")
	flag.BoolVar(&cfg.allSymbols, "all-symbols", false, "replay all symbols present in the source")
	flag.StringVar(&cfg.quote, "quote", "USDT", "quote asset for derived stock markets")
	flag.Float64Var(&cfg.speed, "speed", 100_000, "replay speed multiplier")
	flag.DurationVar(&cfg.duration, "duration", 8*time.Hour, "replay duration")
	flag.IntVar(&cfg.workers, "workers", 1_023, "ordered stock-lane count")
	flag.Int64Var(&cfg.workerPoolCapacity, "worker-pool-capacity", 4_096, "maximum adaptive replay workers")
	flag.IntVar(&cfg.workerPoolBurst, "worker-pool-burst", 2_048, "adaptive replay workers started by a cold burst")
	flag.IntVar(&cfg.queueDepth, "queue-depth", 65_536, "bounded replay queue depth")
	flag.IntVar(&cfg.batchSize, "batch-size", 256, "maximum ordered commands submitted per UDS batch")
	flag.IntVar(&cfg.maxBatchCommands, "max-batch-commands", 128, "maximum expanded Exchange commands in one UDS batch")
	flag.DurationVar(&cfg.batchDelay, "batch-delay", 10*time.Millisecond, "maximum wait to fill an ordered UDS batch")
	flag.Int64Var(&cfg.maxInflightCommands, "max-inflight-commands", 512, "global weighted command limit across replay lanes")
	flag.BoolVar(&cfg.adaptiveRate, "adaptive-rate", true, "enable shared AIMD command-rate control")
	flag.Float64Var(&cfg.initialCommandRate, "initial-rate", defaultAdaptiveInitialRate, "initial adaptive command rate per second")
	flag.Float64Var(&cfg.minCommandRate, "min-rate", defaultAdaptiveMinRate, "minimum adaptive command rate per second")
	flag.Float64Var(&cfg.maxCommandRate, "max-rate", defaultAdaptiveMaxRate, "maximum adaptive command rate per second")
	flag.Float64Var(&cfg.rateIncrease, "rate-increase", defaultAdaptiveRateIncrease, "additive command-rate increase per adjustment window")
	flag.Float64Var(&cfg.rateDecrease, "rate-decrease", defaultAdaptiveRateDecrease, "multiplicative command-rate decrease on overload")
	flag.DurationVar(&cfg.rateAdjustInterval, "rate-adjust-interval", defaultAdaptiveAdjustInterval, "minimum interval between adaptive rate adjustments")
	flag.DurationVar(&cfg.overloadBackoffMin, "overload-backoff-min", defaultOverloadBackoffMin, "minimum overload retry backoff")
	flag.DurationVar(&cfg.overloadBackoffMax, "overload-backoff-max", defaultOverloadBackoffMax, "maximum overload retry backoff")
	flag.IntVar(&cfg.maxOutstanding, "max-outstanding", 65_536, "maximum live exchange orders across the replay process")
	flag.IntVar(&cfg.maxOutstandingPerWorker, "max-outstanding-per-worker", 0, "maximum live orders in one replay worker; 0 uses max-outstanding")
	flag.IntVar(&cfg.maxOutstandingPerMarket, "max-outstanding-per-market", 32_768, "fallback maximum live orders per market when no tier applies")
	flag.IntVar(&cfg.maxOutstandingUltraHot, "max-outstanding-ultra-hot-market", 32_768, "maximum live orders per ultra-hot market")
	flag.IntVar(&cfg.maxOutstandingActive, "max-outstanding-active-market", 4_096, "maximum live orders per active market")
	flag.IntVar(&cfg.maxOutstandingNormal, "max-outstanding-normal-market", 256, "maximum live orders per normal market")
	flag.IntVar(&cfg.maxOutstandingCold, "max-outstanding-cold-market", 64, "maximum live orders per cold market")
	flag.Int64Var(&cfg.ultraHotPeakMessages, "ultra-hot-peak-messages", 100_000, "minimum peak messages per second for an ultra-hot market")
	flag.Int64Var(&cfg.activeMarketPeak, "active-market-peak-messages", 10_000, "minimum peak messages per second for an active market")
	flag.Int64Var(&cfg.normalMarketPeak, "normal-market-peak-messages", 1_000, "minimum peak messages per second for a normal market")
	flag.Int64Var(&cfg.maxSharesPerOrder, "max-shares-per-order", 1_000, "maximum shares retained from one ITCH order")
	flag.Int64Var(&cfg.sizeMultiplier, "size-multiplier", 1, "base quantity multiplier")
	flag.StringVar(&userIDsRaw, "user-ids", "2000-2511", "seeded user IDs, comma-separated or ranges")
	flag.BoolVar(&cfg.loop, "loop", false, "restart source after EOF")
	flag.StringVar(&cfg.metricsAddr, "metrics-addr", "127.0.0.1:39091", "OpenTelemetry/Prometheus listener")
	flag.StringVar(&cfg.runDir, "run-dir", "", "artifact directory")
	flag.StringVar(&cfg.stateRoot, "state-root", "/var/lib/crypto-exchange/nasdaq-multisymbol-soak", "state root")
	flag.DurationVar(&cfg.statusEvery, "status-interval", 30*time.Second, "status sample interval")
	flag.DurationVar(&cfg.requestTimeout, "request-timeout", 15*time.Second, "per-command UDS timeout")
	flag.BoolVar(&cfg.cleanupOnExit, "cleanup-on-exit", true, "cancel live replay orders after exit or duration deadline")
	flag.Parse()

	if cfg.source == "" || cfg.socket == "" || cfg.speed <= 0 || cfg.duration <= 0 ||
		cfg.workers <= 0 || cfg.workerPoolCapacity <= 0 || cfg.workerPoolBurst <= 0 ||
		cfg.queueDepth <= 0 || cfg.batchSize <= 0 || cfg.maxBatchCommands <= 0 || cfg.batchDelay <= 0 ||
		cfg.maxInflightCommands <= 0 || cfg.maxOutstanding <= 0 ||
		cfg.maxOutstandingPerMarket <= 0 || cfg.maxOutstandingUltraHot <= 0 ||
		cfg.maxOutstandingActive <= 0 || cfg.maxOutstandingNormal <= 0 ||
		cfg.maxOutstandingCold <= 0 || cfg.ultraHotPeakMessages <= 0 ||
		cfg.activeMarketPeak <= 0 || cfg.normalMarketPeak <= 0 ||
		cfg.maxSharesPerOrder <= 0 || cfg.sizeMultiplier <= 0 ||
		cfg.statusEvery <= 0 || cfg.requestTimeout <= 0 {
		return config{}, errors.New("source, socket, speed, duration, workers, pool, queue, batch, outstanding, market-tier, size, status, and timeout settings must be positive")
	}
	if cfg.maxOutstandingPerWorker == 0 {
		cfg.maxOutstandingPerWorker = cfg.maxOutstanding
	}
	if cfg.maxOutstandingPerWorker <= 0 {
		return config{}, errors.New("max-outstanding-per-worker must be positive")
	}
	if cfg.maxOutstanding < cfg.maxOutstandingUltraHot {
		return config{}, errors.New("max-outstanding must be at least max-outstanding-ultra-hot-market")
	}
	if cfg.maxOutstanding < cfg.maxOutstandingPerMarket {
		return config{}, errors.New("max-outstanding must be at least max-outstanding-per-market")
	}
	if !(cfg.maxOutstandingUltraHot >= cfg.maxOutstandingActive &&
		cfg.maxOutstandingActive >= cfg.maxOutstandingNormal &&
		cfg.maxOutstandingNormal >= cfg.maxOutstandingCold) {
		return config{}, errors.New("market outstanding limits must be ordered ultra-hot >= active >= normal >= cold")
	}
	if !(cfg.ultraHotPeakMessages > cfg.activeMarketPeak &&
		cfg.activeMarketPeak > cfg.normalMarketPeak) {
		return config{}, errors.New("market peak thresholds must be ordered ultra-hot > active > normal")
	}
	if cfg.workers > cfg.queueDepth {
		return config{}, errors.New("workers must not exceed queue-depth")
	}
	if cfg.workers > 1_023 {
		return config{}, errors.New("workers must not exceed 1023 to preserve unique order-ID node prefixes")
	}
	if cfg.workers > cfg.maxOutstanding {
		return config{}, errors.New("workers must not exceed max-outstanding")
	}
	if cfg.maxInflightCommands < int64(cfg.batchSize) {
		return config{}, errors.New("max-inflight-commands must be at least batch-size")
	}
	if cfg.maxBatchCommands < 2 {
		return config{}, errors.New("max-batch-commands must be at least 2")
	}
	if int64(cfg.maxBatchCommands) > cfg.maxInflightCommands {
		return config{}, errors.New("max-batch-commands must not exceed max-inflight-commands")
	}
	if cfg.adaptiveRate {
		if cfg.initialCommandRate <= 0 || cfg.minCommandRate <= 0 ||
			cfg.maxCommandRate <= 0 || cfg.initialCommandRate < cfg.minCommandRate ||
			cfg.initialCommandRate > cfg.maxCommandRate {
			return config{}, errors.New("adaptive rates must be positive and ordered min <= initial <= max")
		}
		if cfg.rateIncrease <= 0 {
			return config{}, errors.New("rate-increase must be positive")
		}
		if cfg.rateDecrease <= 0 || cfg.rateDecrease >= 1 {
			return config{}, errors.New("rate-decrease must be between 0 and 1")
		}
		if cfg.rateAdjustInterval <= 0 {
			return config{}, errors.New("rate-adjust-interval must be positive")
		}
		if cfg.overloadBackoffMin <= 0 ||
			cfg.overloadBackoffMax < cfg.overloadBackoffMin {
			return config{}, errors.New("overload backoff must be positive and ordered min <= max")
		}
	}
	if cfg.marketsFile != "" && strings.TrimSpace(marketsRaw) == "" {
		fileMarkets, err := readMarketFile(cfg.marketsFile)
		if err != nil {
			return config{}, err
		}
		marketsRaw = strings.Join(fileMarkets, ",")
	}
	markets, err := parseMarkets(marketsRaw)
	if err != nil {
		return config{}, err
	}
	cfg.symbols = parseSymbols(symbolsRaw)
	if cfg.allSymbols {
		cfg.symbols = nil
	}
	if len(markets) == 0 {
		if len(cfg.symbols) == 0 && !cfg.allSymbols {
			markets = []string{"ETH", "BTC"}
		} else if len(cfg.symbols) > 0 {
			for symbol := range cfg.symbols {
				market, err := marketmodel.Name(symbol, cfg.quote)
				if err != nil {
					return config{}, err
				}
				markets = append(markets, market)
			}
			sort.Strings(markets)
		}
	}
	cfg.markets = markets
	cfg.marketByName = make(map[string]struct{}, len(markets))
	cfg.marketByStock = make(map[string]string, len(markets))
	for _, market := range markets {
		pair, err := marketmodel.ParseName(market)
		if err != nil {
			return config{}, err
		}
		cfg.marketByName[market] = struct{}{}
		cfg.marketByStock[pair.Base] = market
	}
	if !cfg.allSymbols {
		for symbol := range cfg.symbols {
			if _, ok := cfg.marketByStock[symbol]; !ok {
				return config{}, fmt.Errorf("symbol %s has no configured market", symbol)
			}
		}
	}
	if cfg.partitionPlanPath != "" {
		plan, err := itchpartition.Load(cfg.partitionPlanPath)
		if err != nil {
			return config{}, err
		}
		cfg.partitionPlan = &plan
		cfg.partitionByLocate = plan.PartitionByStock()
		cfg.marketPeakByLocate = make(map[uint16]int64, len(cfg.partitionByLocate))
		for _, spec := range plan.Partitions {
			for _, stock := range spec.Stocks {
				cfg.marketPeakByLocate[stock.StockLocate] = stock.PeakMessages1s
			}
		}
		cfg.workers = plan.PartitionCount
		cfg.cpuIDs = plan.CPUSet()
		if cfg.workers > cfg.queueDepth {
			return config{}, errors.New("partition count must not exceed queue-depth")
		}
		if cfg.workers > 1_023 {
			return config{}, errors.New("partition count must not exceed 1023")
		}
		if cfg.workers > cfg.maxOutstanding {
			return config{}, errors.New("partition count must not exceed max-outstanding")
		}
		if cfg.pinCPUs {
			allowed, err := itchpartition.AllowedCPUs()
			if err != nil {
				return config{}, err
			}
			allowedSet := make(map[int]struct{}, len(allowed))
			for _, cpu := range allowed {
				allowedSet[cpu] = struct{}{}
			}
			for _, cpu := range cfg.cpuIDs {
				if _, ok := allowedSet[cpu]; !ok {
					return config{}, fmt.Errorf(
						"partition plan CPU %d is outside allowed CPU set %v",
						cpu,
						allowed,
					)
				}
			}
		}
	}
	if cfg.prepartitionDir != "" && cfg.partitionPlan == nil {
		return config{}, errors.New("prepartition-dir requires partition-plan")
	}
	cfg.userIDs, err = parseUserIDs(userIDsRaw)
	if err != nil {
		return config{}, err
	}
	if int64(cfg.workerPoolBurst) > cfg.workerPoolCapacity {
		cfg.workerPoolBurst = int(cfg.workerPoolCapacity)
	}
	if cfg.runDir == "" {
		cfg.runDir = filepath.Join(
			cfg.stateRoot,
			"runs",
			time.Now().UTC().Format("20060102T150405Z"),
		)
	}
	return cfg, nil
}

func (c config) partitionFor(message itchreplay.Message) (int, bool) {
	if len(c.partitionByLocate) > 0 {
		partition, ok := c.partitionByLocate[message.StockLocate]
		return partition, ok
	}
	if len(c.partitionByLocate) == 0 && c.partitionPlan == nil {
		return int(message.StockLocate) % c.workers, true
	}
	return 0, false
}

func (c config) maxOutstandingForMarket(stockLocate uint16) int {
	peak, ok := c.marketPeakByLocate[stockLocate]
	if !ok {
		return c.maxOutstandingPerMarket
	}
	switch {
	case peak >= c.ultraHotPeakMessages:
		return c.maxOutstandingUltraHot
	case peak >= c.activeMarketPeak:
		return c.maxOutstandingActive
	case peak >= c.normalMarketPeak:
		return c.maxOutstandingNormal
	default:
		return c.maxOutstandingCold
	}
}

func run(cfg config) error {
	if err := os.MkdirAll(cfg.runDir, 0o750); err != nil {
		return fmt.Errorf("create run directory: %w", err)
	}
	if err := pointCurrentRun(cfg.stateRoot, cfg.runDir); err != nil {
		return err
	}
	logFile, err := os.OpenFile(filepath.Join(cfg.runDir, "itch-replay.log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o640)
	if err != nil {
		return fmt.Errorf("open replay log: %w", err)
	}
	defer logFile.Close()
	logrus.SetOutput(io.MultiWriter(os.Stdout, logFile))
	logrus.SetFormatter(&logrus.JSONFormatter{TimestampFormat: time.RFC3339Nano})
	logrus.WithFields(logrus.Fields{
		"source":                 cfg.source,
		"socket":                 cfg.socket,
		"markets":                cfg.markets,
		"partition_plan":         cfg.partitionPlanPath,
		"prepartition_dir":       cfg.prepartitionDir,
		"partitions":             cfg.workers,
		"partition_cpus":         cfg.cpuIDs,
		"pin_cpus":               cfg.pinCPUs,
		"quote":                  cfg.quote,
		"symbols":                len(cfg.symbols),
		"speed":                  cfg.speed,
		"duration":               cfg.duration.String(),
		"workers":                cfg.workers,
		"worker_pool_capacity":   cfg.workerPoolCapacity,
		"worker_pool_burst":      cfg.workerPoolBurst,
		"queue_depth":            cfg.queueDepth,
		"batch_size":             cfg.batchSize,
		"max_batch_commands":     cfg.maxBatchCommands,
		"batch_delay":            cfg.batchDelay,
		"max_inflight_commands":  cfg.maxInflightCommands,
		"adaptive_rate":          cfg.adaptiveRate,
		"initial_command_rate":   cfg.initialCommandRate,
		"min_command_rate":       cfg.minCommandRate,
		"max_command_rate":       cfg.maxCommandRate,
		"rate_increase":          cfg.rateIncrease,
		"rate_decrease":          cfg.rateDecrease,
		"rate_adjust_interval":   cfg.rateAdjustInterval,
		"overload_backoff_min":   cfg.overloadBackoffMin,
		"overload_backoff_max":   cfg.overloadBackoffMax,
		"max_outstanding":        cfg.maxOutstanding,
		"max_outstanding_worker": cfg.maxOutstandingPerWorker,
		"max_outstanding_market": cfg.maxOutstandingPerMarket,
		"max_outstanding_ultra":  cfg.maxOutstandingUltraHot,
		"max_outstanding_active": cfg.maxOutstandingActive,
		"max_outstanding_normal": cfg.maxOutstandingNormal,
		"max_outstanding_cold":   cfg.maxOutstandingCold,
		"ultra_hot_peak":         cfg.ultraHotPeakMessages,
		"active_market_peak":     cfg.activeMarketPeak,
		"normal_market_peak":     cfg.normalMarketPeak,
		"cleanup_on_exit":        cfg.cleanupOnExit,
		"user_count":             len(cfg.userIDs),
		"loop":                   cfg.loop,
		"run_dir":                cfg.runDir,
	}).Info("starting NASDAQ ITCH replay")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	runCtx, cancel := context.WithTimeout(ctx, cfg.duration)
	defer cancel()

	provider, err := observability.Setup(runCtx, observability.Config{
		ServiceName:    "crypto-exchange-itch-replay",
		ServiceVersion: os.Getenv("BUILD_VERSION"),
		MetricsAddr:    cfg.metricsAddr,
		PprofEnabled:   true,
	})
	if err != nil {
		return fmt.Errorf("initialize telemetry: %w", err)
	}
	defer func() {
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutdownCancel()
		_ = provider.Shutdown(shutdownCtx)
	}()
	go markProviderProgress(runCtx, provider)

	state := newRunState()
	metrics, err := newReplayMetrics(provider.Meter(), state)
	if err != nil {
		return fmt.Errorf("initialize replay metrics: %w", err)
	}
	if err := metrics.validate(); err != nil {
		return err
	}
	provider.SetChecks(
		func() error { return nil },
		func() error {
			if !state.ready.Load() {
				return errors.New("replay workers are not ready")
			}
			return nil
		},
	)
	provider.MarkProgress()

	workerCtx, workerCancel := context.WithCancel(context.Background())
	workers, scheduler, err := runWorkers(workerCtx, cfg, state, metrics)
	if err != nil {
		workerCancel()
		if scheduler != nil {
			scheduler.close()
		}
		return err
	}
	state.ready.Store(true)
	defer func() {
		if cfg.cleanupOnExit {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
			if err := resetWorkers(cleanupCtx, workers, scheduler, state, true); err != nil {
				logrus.WithError(err).Warn("NASDAQ replay exit cleanup did not complete")
			}
			cleanupCancel()
		}
		cancel()
		workerCancel()
		scheduler.close()
		writeStatus(filepath.Join(cfg.runDir, "summary.json"), state)
		writeHeapProfile(filepath.Join(cfg.runDir, "heap-final.pprof"))
	}()

	statusDone := startStatusWriter(runCtx, cfg, state)
	defer close(statusDone)

	result := replayResult{Reason: "duration-complete"}
	err = replaySource(runCtx, cfg, state, metrics, workers, scheduler)
	if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		result.Reason = "source-error"
		result.Err = err.Error()
	}
	result.FinishedAt = time.Now().UTC()
	writeResult(filepath.Join(cfg.runDir, "result.json"), result)
	if result.Err != "" {
		return err
	}
	return nil
}

func markProviderProgress(ctx context.Context, provider *observability.Provider) {
	if provider == nil {
		return
	}
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			provider.MarkProgress()
		}
	}
}

func replayPrepartitionedSource(
	ctx context.Context,
	cfg config,
	state *runState,
	metrics *replayMetrics,
	workers []*replayWorker,
	scheduler *workerScheduler,
) error {
	if err := verifyPrepartitionDir(cfg.prepartitionDir, len(workers)); err != nil {
		return err
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		cycleCtx, cancel := context.WithCancel(ctx)
		errCh := make(chan error, len(workers))
		var wait sync.WaitGroup
		for id, worker := range workers {
			id, worker := id, worker
			wait.Add(1)
			go func() {
				defer wait.Done()
				path := filepath.Join(cfg.prepartitionDir, itchpartition.ChunkFilename(id))
				if err := replayPartitionFile(cycleCtx, cfg, state, metrics, scheduler, worker, path); err != nil {
					errCh <- fmt.Errorf("replay partition %d: %w", id, err)
					cancel()
				}
			}()
		}
		wait.Wait()
		cancel()
		close(errCh)

		var firstErr error
		for err := range errCh {
			if firstErr == nil && !errors.Is(err, context.Canceled) {
				firstErr = err
			}
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if firstErr != nil {
			return firstErr
		}
		if err := resetWorkers(ctx, workers, scheduler, state, false); err != nil {
			return err
		}
		state.sourceLoops.Add(1)
		logrus.WithFields(logrus.Fields{
			"source_loops": state.sourceLoops.Load(),
			"messages":     state.messages.Load(),
			"commands":     state.commands.Load(),
			"partitions":   len(workers),
		}).Info("NASDAQ ITCH prepartitioned source completed one replay cycle")
		if !cfg.loop {
			return nil
		}
	}
}

type prepartitionManifest struct {
	Version        int      `json:"version"`
	PartitionCount int      `json:"partition_count"`
	Partitions     []uint64 `json:"partition_messages"`
}

func verifyPrepartitionDir(dir string, workers int) error {
	contents, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		return fmt.Errorf("read prepartition manifest: %w", err)
	}
	var manifest prepartitionManifest
	if err := json.Unmarshal(contents, &manifest); err != nil {
		return fmt.Errorf("decode prepartition manifest: %w", err)
	}
	if manifest.Version != 1 ||
		manifest.PartitionCount != workers ||
		len(manifest.Partitions) != workers {
		return fmt.Errorf(
			"prepartition manifest count version=%d count=%d partitions=%d workers=%d",
			manifest.Version,
			manifest.PartitionCount,
			len(manifest.Partitions),
			workers,
		)
	}
	for id := 0; id < workers; id++ {
		path := filepath.Join(dir, itchpartition.ChunkFilename(id))
		info, err := os.Stat(path)
		if err != nil {
			return fmt.Errorf("inspect prepartition %d: %w", id, err)
		}
		if info.Size() == 0 {
			return fmt.Errorf("prepartition %d is empty", id)
		}
	}
	return nil
}

func replayPartitionFile(
	ctx context.Context,
	cfg config,
	state *runState,
	metrics *replayMetrics,
	scheduler *workerScheduler,
	worker *replayWorker,
	path string,
) error {
	const accountingBatchSize = 4_096
	reader, err := itchreplay.Open(path)
	if err != nil {
		return err
	}
	defer reader.Close()

	var (
		pendingMessages  uint64
		pendingRelevant  uint64
		pendingSkipped   uint64
		pendingLastStock string
		firstTimestamp   uint64
		cycleStart       = time.Now()
	)
	flushAccounting := func() {
		if pendingMessages > 0 {
			state.messages.Add(pendingMessages)
			metrics.recordMessages(ctx, int64(pendingMessages))
			pendingMessages = 0
		}
		if pendingRelevant > 0 {
			state.relevant.Add(pendingRelevant)
			pendingRelevant = 0
		}
		if pendingSkipped > 0 {
			state.skipped.Add(pendingSkipped)
			pendingSkipped = 0
		}
		if pendingLastStock != "" {
			state.lastStock.Store(pendingLastStock)
			pendingLastStock = ""
		}
	}
	defer flushAccounting()

	for {
		message, err := reader.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		pendingMessages++
		if message.Stock == "" && (cfg.allSymbols || len(cfg.symbols) > 0) {
			pendingSkipped++
			if pendingMessages >= accountingBatchSize {
				flushAccounting()
			}
			continue
		}
		if len(cfg.symbols) > 0 {
			if _, ok := cfg.symbols[message.Stock]; !ok {
				pendingSkipped++
				if pendingMessages >= accountingBatchSize {
					flushAccounting()
				}
				continue
			}
		}
		if firstTimestamp == 0 {
			firstTimestamp = message.TimestampNanos
			cycleStart = time.Now()
		}
		pace(ctx, cycleStart, firstTimestamp, message.TimestampNanos, cfg.speed)
		pendingRelevant++
		pendingLastStock = message.Stock
		if err := scheduler.enqueue(ctx, worker, replayJob{message: message}); err != nil {
			return err
		}
		if pendingMessages >= accountingBatchSize {
			flushAccounting()
		}
	}
}

func replaySource(
	ctx context.Context,
	cfg config,
	state *runState,
	metrics *replayMetrics,
	workers []*replayWorker,
	scheduler *workerScheduler,
) error {
	if cfg.prepartitionDir != "" {
		return replayPrepartitionedSource(ctx, cfg, state, metrics, workers, scheduler)
	}
	const accountingBatchSize = 4_096
	var (
		pendingMessages  uint64
		pendingRelevant  uint64
		pendingSkipped   uint64
		pendingLastStock string
	)
	flushAccounting := func() {
		if pendingMessages > 0 {
			state.messages.Add(pendingMessages)
			metrics.recordMessages(ctx, int64(pendingMessages))
			pendingMessages = 0
		}
		if pendingRelevant > 0 {
			state.relevant.Add(pendingRelevant)
			pendingRelevant = 0
		}
		if pendingSkipped > 0 {
			state.skipped.Add(pendingSkipped)
			pendingSkipped = 0
		}
		if pendingLastStock != "" {
			state.lastStock.Store(pendingLastStock)
			pendingLastStock = ""
		}
	}
	defer flushAccounting()

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		reader, err := itchreplay.Open(cfg.source)
		if err != nil {
			return err
		}
		cycleStart := time.Now()
		var firstTimestamp uint64
		for {
			message, err := reader.Next()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				_ = reader.Close()
				return err
			}
			pendingMessages++
			if message.Stock == "" && (cfg.allSymbols || len(cfg.symbols) > 0) {
				pendingSkipped++
				if pendingMessages >= accountingBatchSize {
					flushAccounting()
				}
				continue
			}
			if len(cfg.symbols) > 0 {
				if _, ok := cfg.symbols[message.Stock]; !ok {
					pendingSkipped++
					if pendingMessages >= accountingBatchSize {
						flushAccounting()
					}
					continue
				}
			}
			if firstTimestamp == 0 {
				firstTimestamp = message.TimestampNanos
				cycleStart = time.Now()
			}
			pace(ctx, cycleStart, firstTimestamp, message.TimestampNanos, cfg.speed)
			pendingRelevant++
			pendingLastStock = message.Stock
			partition, ok := cfg.partitionFor(message)
			if !ok {
				pendingSkipped++
				if pendingMessages >= accountingBatchSize {
					flushAccounting()
				}
				continue
			}
			worker := workers[partition]
			job := replayJob{message: message}
			if err := scheduler.enqueue(ctx, worker, job); err != nil {
				_ = reader.Close()
				return err
			}
			if pendingMessages >= accountingBatchSize {
				flushAccounting()
			}
		}
		_ = reader.Close()
		if err := resetWorkers(ctx, workers, scheduler, state, false); err != nil {
			return err
		}
		state.sourceLoops.Add(1)
		logrus.WithFields(logrus.Fields{
			"source_loops": state.sourceLoops.Load(),
			"messages":     state.messages.Load(),
			"commands":     state.commands.Load(),
		}).Info("NASDAQ ITCH source completed one replay cycle")
		if !cfg.loop {
			return nil
		}
	}
}

func resetWorkers(
	ctx context.Context,
	workers []*replayWorker,
	scheduler *workerScheduler,
	state *runState,
	dropPending bool,
) error {
	resetCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	dones := make([]chan error, len(workers))
	for i, worker := range workers {
		if dropPending {
			worker.dropQueued()
		}
		done := make(chan error, 1)
		dones[i] = done
		job := replayJob{reset: true, done: done}
		if err := scheduler.enqueue(resetCtx, worker, job); err != nil {
			return err
		}
	}
	var cleanupErrors []error
	for i, done := range dones {
		select {
		case err := <-done:
			if err != nil {
				cleanupErrors = append(cleanupErrors, fmt.Errorf(
					"worker %d cleanup: %w",
					i,
					err,
				))
			}
		case <-resetCtx.Done():
			return resetCtx.Err()
		}
	}
	return errors.Join(cleanupErrors...)
}

func pace(ctx context.Context, started time.Time, first, current uint64, speed float64) {
	if first == 0 || current <= first || speed <= 0 {
		return
	}
	target := started.Add(time.Duration(float64(current-first) / speed))
	wait := time.Until(target)
	if wait <= 500*time.Microsecond {
		return
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}

func pointCurrentRun(root, runDir string) error {
	if err := os.MkdirAll(filepath.Join(root, "runs"), 0o750); err != nil {
		return fmt.Errorf("create state root: %w", err)
	}
	current := filepath.Join(root, "current")
	tmp := current + ".tmp"
	_ = os.Remove(tmp)
	if err := os.Symlink(runDir, tmp); err != nil {
		return fmt.Errorf("create current run symlink: %w", err)
	}
	if err := os.Rename(tmp, current); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("replace current run symlink: %w", err)
	}
	return nil
}

func startStatusWriter(ctx context.Context, cfg config, state *runState) chan struct{} {
	done := make(chan struct{})
	go func() {
		ticker := time.NewTicker(cfg.statusEvery)
		defer ticker.Stop()
		file, err := os.OpenFile(filepath.Join(cfg.runDir, "status.jsonl"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o640)
		if err != nil {
			logrus.WithError(err).Error("open replay status file")
			return
		}
		defer file.Close()
		encoder := json.NewEncoder(file)
		for {
			select {
			case <-ctx.Done():
				return
			case <-done:
				return
			case <-ticker.C:
				snapshot := state.snapshot()
				_ = encoder.Encode(snapshot)
				logrus.WithFields(logrus.Fields{
					"messages":     snapshot.Messages,
					"commands":     snapshot.Commands,
					"attempts":     snapshot.Attempts,
					"overloads":    snapshot.Overloads,
					"batches":      snapshot.Batches,
					"live_orders":  snapshot.LiveOrders,
					"queue_depth":  snapshot.QueueDepth,
					"pool_workers": snapshot.PoolWorkers,
					"pool_queued":  snapshot.PoolQueued,
					"p99_ms":       snapshot.P99MS,
					"errors":       snapshot.Errors,
					"command_rate": snapshot.CommandRate,
				}).Info("NASDAQ replay status")
			}
		}
	}()
	return done
}

func writeStatus(path string, state *runState) {
	file, err := os.Create(path)
	if err != nil {
		logrus.WithError(err).Warn("write replay summary")
		return
	}
	defer file.Close()
	_ = json.NewEncoder(file).Encode(state.snapshot())
}

func writeResult(path string, result replayResult) {
	file, err := os.Create(path)
	if err != nil {
		logrus.WithError(err).Warn("write replay result")
		return
	}
	defer file.Close()
	_ = json.NewEncoder(file).Encode(result)
}

func writeHeapProfile(path string) {
	file, err := os.Create(path)
	if err != nil {
		logrus.WithError(err).Warn("write replay heap profile")
		return
	}
	defer file.Close()
	_ = pprof.WriteHeapProfile(file)
}

func readMarketFile(path string) ([]string, error) {
	contents, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read markets file: %w", err)
	}
	markets := make([]string, 0)
	for _, line := range strings.Split(string(contents), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		markets = append(markets, line)
	}
	if len(markets) == 0 {
		return nil, fmt.Errorf("markets file %q is empty", path)
	}
	return markets, nil
}

func parseMarkets(raw string) ([]string, error) {
	parts := strings.Split(raw, ",")
	markets := make([]string, 0, len(parts))
	seen := make(map[string]struct{}, len(parts))
	for _, part := range parts {
		market := strings.ToUpper(strings.TrimSpace(part))
		if market == "" {
			continue
		}
		if _, ok := seen[market]; ok {
			continue
		}
		seen[market] = struct{}{}
		markets = append(markets, market)
	}
	if len(markets) == 0 {
		return nil, nil
	}
	return markets, nil
}

func parseSymbols(raw string) map[string]struct{} {
	result := make(map[string]struct{})
	for _, part := range strings.Split(raw, ",") {
		symbol := strings.ToUpper(strings.TrimSpace(part))
		if symbol != "" {
			result[symbol] = struct{}{}
		}
	}
	return result
}

func parseUserIDs(raw string) ([]int64, error) {
	var result []int64
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		if strings.Contains(part, "-") {
			bounds := strings.SplitN(part, "-", 2)
			start, err := strconv.ParseInt(bounds[0], 10, 64)
			if err != nil || start <= 0 {
				return nil, fmt.Errorf("invalid user id range %q", part)
			}
			end, err := strconv.ParseInt(bounds[1], 10, 64)
			if err != nil || end < start {
				return nil, fmt.Errorf("invalid user id range %q", part)
			}
			for value := start; value <= end; value++ {
				result = append(result, value)
			}
			continue
		}
		value, err := strconv.ParseInt(part, 10, 64)
		if err != nil || value <= 0 {
			return nil, fmt.Errorf("invalid user id %q", part)
		}
		result = append(result, value)
	}
	if len(result) == 0 {
		return nil, errors.New("user-ids must not be empty")
	}
	return result, nil
}
