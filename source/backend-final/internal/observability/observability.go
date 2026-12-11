package observability

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/contrib/instrumentation/runtime"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	prometheusexporter "go.opentelemetry.io/otel/exporters/prometheus"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.37.0"
)

type Config struct {
	ServiceName    string
	ServiceVersion string
	MetricsAddr    string
	PprofEnabled   bool
}

type MarketSnapshot struct {
	ActiveOrders int
	BidLevels    int
	AskLevels    int
}

// Snapshot is a point-in-time view of the exchange runtime. It intentionally
// contains only low-cardinality values suitable for Prometheus labels.
type Snapshot struct {
	InFlight                    int64
	Accepted                    uint64
	Sequenced                   uint64
	RejectedOverload            uint64
	RejectedInFlight            uint64
	RejectedIngressFull         uint64
	WALBatches                  uint64
	WALRecords                  uint64
	MaxObservedBatch            uint64
	MaxObservedBatchBytes       uint64
	IngressQueueSize            int
	OrderingQueueSize           int
	WALBaseIndex                uint64
	WALDurableIndex             uint64
	WALLastIndex                uint64
	LastProgressUnix            int64
	AccountQueueDepth           int64
	AccountQueueCapacity        int64
	AccountBatches              uint64
	AccountCommands             uint64
	AccountDomainErrors         uint64
	AccountFailedBatches        uint64
	AccountMaxBatch             uint64
	AccountBatchDuration        uint64
	AccountMaxBatchDuration     uint64
	AccountDurableIndex         uint64
	AccountProjectionIndex      uint64
	AccountProjectionLag        uint64
	AccountProjectionLagSeconds float64
	AccountSnapshotIndex        uint64
	AccountUnifiedCommandIndex  uint64
	AccountProjectionErrors     uint64
	BatchPoolWorkers            int64
	BatchPoolIdleWorkers        int64
	BatchPoolQueued             int64
	BatchPoolPending            int64
	BatchPoolCapacity           int64
	PersistenceShards           int
	OutboxBacklog               int64
	KafkaPublishedTrades        uint64
	KafkaDispatchRetries        uint64
	KafkaCursorLag              int64
	SnapshotLastDuration        uint64
	SnapshotWALIndex            uint64
	TradeCount                  uint64
	TradeQuantity               float64
	ConfiguredMarkets           int
	ActiveMarkets               int
	TotalActiveOrders           int
	TotalBidLevels              int
	TotalAskLevels              int
	Markets                     map[string]MarketSnapshot
}

type Provider struct {
	config Config

	registry       *prometheus.Registry
	meterProvider  *sdkmetric.MeterProvider
	tracerProvider *sdktrace.TracerProvider
	meter          metric.Meter

	metricsServer *http.Server
	listener      net.Listener

	checksMu  sync.RWMutex
	liveness  func() error
	readiness func() error
	checksSet bool

	lastProgressUnix atomic.Int64

	ready        metric.Int64ObservableGauge
	progressUnix metric.Int64ObservableGauge
}

func Setup(ctx context.Context, config Config) (*Provider, error) {
	config.ServiceName = strings.TrimSpace(config.ServiceName)
	if config.ServiceName == "" {
		config.ServiceName = "crypto-exchange"
	}
	if strings.TrimSpace(config.MetricsAddr) == "" {
		config.MetricsAddr = "127.0.0.1:39090"
	}

	registry := prometheus.NewRegistry()
	if err := registry.Register(newProcessCollector()); err != nil {
		return nil, fmt.Errorf("observability: register process metrics: %w", err)
	}

	exporter, err := prometheusexporter.New(
		prometheusexporter.WithRegisterer(registry),
		prometheusexporter.WithoutScopeInfo(),
	)
	if err != nil {
		return nil, fmt.Errorf("observability: create Prometheus exporter: %w", err)
	}

	res, err := resource.New(
		ctx,
		resource.WithFromEnv(),
		resource.WithTelemetrySDK(),
		resource.WithProcess(),
		resource.WithAttributes(
			semconv.ServiceName(config.ServiceName),
			semconv.ServiceVersion(config.ServiceVersion),
			attribute.String("deployment.environment.name", environment()),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("observability: create resource: %w", err)
	}

	meterProvider := sdkmetric.NewMeterProvider(
		sdkmetric.WithResource(res),
		sdkmetric.WithReader(exporter),
	)
	otel.SetMeterProvider(meterProvider)
	if err := runtime.Start(runtime.WithMeterProvider(meterProvider)); err != nil {
		_ = meterProvider.Shutdown(ctx)
		return nil, fmt.Errorf("observability: start Go runtime metrics: %w", err)
	}

	provider := &Provider{
		config:           config,
		registry:         registry,
		meterProvider:    meterProvider,
		meter:            meterProvider.Meter("crypto-exchange"),
		lastProgressUnix: atomic.Int64{},
	}
	provider.MarkProgress()

	if err := provider.registerHealthMetrics(); err != nil {
		_ = provider.Shutdown(ctx)
		return nil, err
	}

	tracerProvider, err := setupTracing(ctx, res)
	if err != nil {
		_ = provider.Shutdown(ctx)
		return nil, err
	}
	provider.tracerProvider = tracerProvider

	listener, err := net.Listen("tcp", config.MetricsAddr)
	if err != nil {
		_ = provider.Shutdown(ctx)
		return nil, fmt.Errorf("observability: listen on %s: %w", config.MetricsAddr, err)
	}
	provider.listener = listener
	provider.metricsServer = &http.Server{
		Handler:           provider.mux(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		if err := provider.metricsServer.Serve(listener); err != nil &&
			!errors.Is(err, http.ErrServerClosed) {
			_ = provider.Shutdown(context.Background())
		}
	}()

	return provider, nil
}

func setupTracing(ctx context.Context, res *resource.Resource) (*sdktrace.TracerProvider, error) {
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	if strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")) == "" {
		return nil, nil
	}

	exporter, err := otlptracehttp.New(ctx)
	if err != nil {
		return nil, fmt.Errorf("observability: create OTLP trace exporter: %w", err)
	}
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exporter),
		sdktrace.WithResource(res),
	)
	otel.SetTracerProvider(provider)
	return provider, nil
}

func (p *Provider) Meter() metric.Meter {
	return p.meter
}

func (p *Provider) MetricsAddr() string {
	if p.listener == nil {
		return ""
	}
	return p.listener.Addr().String()
}

func (p *Provider) SetChecks(liveness, readiness func() error) {
	p.checksMu.Lock()
	p.liveness = liveness
	p.readiness = readiness
	p.checksSet = true
	p.checksMu.Unlock()
}

func (p *Provider) MarkProgress() {
	p.lastProgressUnix.Store(time.Now().Unix())
}

func (p *Provider) RegisterExchangeMetrics(source func() Snapshot) error {
	if source == nil {
		return fmt.Errorf("observability: exchange metric source must not be nil")
	}

	inFlight, err := p.meter.Int64ObservableGauge(
		"crypto.exchange.sequencer.in_flight",
		metric.WithDescription("Commands admitted but not yet completed."),
	)
	if err != nil {
		return err
	}
	ingressDepth, err := p.meter.Int64ObservableGauge(
		"crypto.exchange.sequencer.ingress.queue.depth",
		metric.WithDescription("Commands waiting in the sequencer ingress ring."),
	)
	if err != nil {
		return err
	}
	orderingDepth, err := p.meter.Int64ObservableGauge(
		"crypto.exchange.sequencer.ordering.queue.depth",
		metric.WithDescription("Ordered batches waiting for WAL durability."),
	)
	if err != nil {
		return err
	}
	accepted, err := p.meter.Int64ObservableCounter(
		"crypto.exchange.sequencer.accepted",
		metric.WithDescription("Commands accepted into sequencer admission."),
	)
	if err != nil {
		return err
	}
	sequenced, err := p.meter.Int64ObservableCounter(
		"crypto.exchange.sequencer.sequenced",
		metric.WithDescription("Commands assigned an authoritative sequence."),
	)
	if err != nil {
		return err
	}
	rejectedOverload, err := p.meter.Int64ObservableCounter(
		"crypto.exchange.sequencer.rejected.overload",
		metric.WithDescription("Commands rejected because sequencer capacity was exhausted."),
	)
	if err != nil {
		return err
	}
	rejectedInFlight, err := p.meter.Int64ObservableCounter(
		"crypto.exchange.sequencer.rejected.in_flight",
		metric.WithDescription("Commands rejected by the in-flight admission limit."),
	)
	if err != nil {
		return err
	}
	rejectedIngress, err := p.meter.Int64ObservableCounter(
		"crypto.exchange.sequencer.rejected.ingress_full",
		metric.WithDescription("Commands rejected by the bounded ingress ring."),
	)
	if err != nil {
		return err
	}
	walBatches, err := p.meter.Int64ObservableCounter(
		"crypto.exchange.wal.batches",
		metric.WithDescription("Durable WAL batches."),
	)
	if err != nil {
		return err
	}
	walRecords, err := p.meter.Int64ObservableCounter(
		"crypto.exchange.wal.records",
		metric.WithDescription("Durable WAL command records."),
	)
	if err != nil {
		return err
	}
	walBatchMax, err := p.meter.Int64ObservableGauge(
		"crypto.exchange.wal.batch.max.records",
		metric.WithDescription("Maximum observed records in one WAL batch."),
	)
	if err != nil {
		return err
	}
	walBatchBytesMax, err := p.meter.Int64ObservableGauge(
		"crypto.exchange.wal.batch.max.bytes",
		metric.WithDescription("Maximum observed encoded bytes in one WAL batch."),
	)
	if err != nil {
		return err
	}
	walBase, err := p.meter.Int64ObservableGauge(
		"crypto.exchange.wal.base.index",
		metric.WithDescription("Oldest WAL index retained after snapshot truncation."),
	)
	if err != nil {
		return err
	}
	walDurable, err := p.meter.Int64ObservableGauge(
		"crypto.exchange.wal.durable.index",
		metric.WithDescription("Latest fdatasync-durable WAL index."),
	)
	if err != nil {
		return err
	}
	walLast, err := p.meter.Int64ObservableGauge(
		"crypto.exchange.wal.last.index",
		metric.WithDescription("Latest WAL index observed on disk."),
	)
	if err != nil {
		return err
	}
	accountQueueDepth, err := p.meter.Int64ObservableGauge(
		"crypto.exchange.account.queue.depth",
		metric.WithDescription("Account commands waiting in the single-writer queue."),
	)
	if err != nil {
		return err
	}
	accountQueueCapacity, err := p.meter.Int64ObservableGauge(
		"crypto.exchange.account.queue.capacity",
		metric.WithDescription("Configured account single-writer queue capacity."),
	)
	if err != nil {
		return err
	}
	accountBatches, err := p.meter.Int64ObservableCounter(
		"crypto.exchange.account.batches",
		metric.WithDescription("Committed account batch transactions."),
	)
	if err != nil {
		return err
	}
	accountCommands, err := p.meter.Int64ObservableCounter(
		"crypto.exchange.account.commands",
		metric.WithDescription("Account commands committed by the single writer."),
	)
	if err != nil {
		return err
	}
	accountDomainErrors, err := p.meter.Int64ObservableCounter(
		"crypto.exchange.account.domain.errors",
		metric.WithDescription("Deterministic account business rejections."),
	)
	if err != nil {
		return err
	}
	accountFailedBatches, err := p.meter.Int64ObservableCounter(
		"crypto.exchange.account.failed.batches",
		metric.WithDescription("Account batch transactions aborted by infrastructure errors."),
	)
	if err != nil {
		return err
	}
	accountMaxBatch, err := p.meter.Int64ObservableGauge(
		"crypto.exchange.account.batch.max.records",
		metric.WithDescription("Maximum command count observed in one account batch."),
	)
	if err != nil {
		return err
	}
	accountBatchDuration, err := p.meter.Float64ObservableCounter(
		"crypto.exchange.account.batch.duration.seconds",
		metric.WithDescription("Cumulative account batch transaction duration."),
	)
	if err != nil {
		return err
	}
	accountMaxBatchDuration, err := p.meter.Float64ObservableGauge(
		"crypto.exchange.account.batch.max.duration.seconds",
		metric.WithDescription("Maximum observed account batch transaction duration."),
	)
	if err != nil {
		return err
	}
	accountDurableIndex, err := p.meter.Int64ObservableGauge(
		"crypto.exchange.account.durable.index",
		metric.WithDescription("Deprecated alias of the unified account command index."),
	)
	if err != nil {
		return err
	}
	accountProjectionIndex, err := p.meter.Int64ObservableGauge(
		"crypto.exchange.account.projection.index",
		metric.WithDescription("Latest unified command index applied to compact balance projection."),
	)
	if err != nil {
		return err
	}
	accountProjectionLag, err := p.meter.Int64ObservableGauge(
		"crypto.exchange.account.projection.lag",
		metric.WithDescription("Unified command indexes not yet reflected in compact balance projection."),
	)
	if err != nil {
		return err
	}
	accountProjectionLagSeconds, err := p.meter.Float64ObservableGauge(
		"crypto.exchange.account.projection.lag.seconds",
		metric.WithDescription("Age of the oldest unified command not yet reflected in compact balance projection."),
	)
	if err != nil {
		return err
	}
	accountSnapshotIndex, err := p.meter.Int64ObservableGauge(
		"crypto.exchange.account.snapshot.index",
		metric.WithDescription("Latest unified command index captured by an account snapshot."),
	)
	if err != nil {
		return err
	}
	accountUnifiedCommandIndex, err := p.meter.Int64ObservableGauge(
		"crypto.exchange.account.unified.command.index",
		metric.WithDescription("Latest command-WAL index applied by the unified account state machine."),
	)
	if err != nil {
		return err
	}
	accountProjectionErrors, err := p.meter.Int64ObservableCounter(
		"crypto.exchange.account.projection.errors",
		metric.WithDescription("Account projection apply failures."),
	)
	if err != nil {
		return err
	}
	batchPoolWorkers, err := p.meter.Int64ObservableGauge(
		"crypto.exchange.batch.pool.workers",
		metric.WithDescription("Currently active adaptive batch preflight workers."),
	)
	if err != nil {
		return err
	}
	batchPoolIdleWorkers, err := p.meter.Int64ObservableGauge(
		"crypto.exchange.batch.pool.idle.workers",
		metric.WithDescription("Idle adaptive batch preflight workers."),
	)
	if err != nil {
		return err
	}
	batchPoolQueued, err := p.meter.Int64ObservableGauge(
		"crypto.exchange.batch.pool.queued",
		metric.WithDescription("Batch preflight tasks waiting for a worker."),
	)
	if err != nil {
		return err
	}
	batchPoolPending, err := p.meter.Int64ObservableGauge(
		"crypto.exchange.batch.pool.pending",
		metric.WithDescription("Accepted batch preflight tasks not yet completed."),
	)
	if err != nil {
		return err
	}
	batchPoolCapacity, err := p.meter.Int64ObservableGauge(
		"crypto.exchange.batch.pool.capacity",
		metric.WithDescription("Configured maximum adaptive batch preflight workers."),
	)
	if err != nil {
		return err
	}
	persistenceShards, err := p.meter.Int64ObservableGauge(
		"crypto.exchange.persistence.shards",
		metric.WithDescription("Active full-persistence shards."),
	)
	if err != nil {
		return err
	}
	outboxBacklog, err := p.meter.Int64ObservableGauge(
		"crypto.exchange.outbox.backlog.records",
		metric.WithDescription("Records not yet acknowledged through the default outbox cursors."),
	)
	if err != nil {
		return err
	}
	kafkaPublishedTrades, err := p.meter.Int64ObservableCounter(
		"crypto.exchange.kafka.dispatcher.published.trades",
		metric.WithDescription("Trades acknowledged by Kafka dispatch."),
	)
	if err != nil {
		return err
	}
	kafkaDispatchRetries, err := p.meter.Int64ObservableCounter(
		"crypto.exchange.kafka.dispatcher.retries",
		metric.WithDescription("Kafka dispatch retries."),
	)
	if err != nil {
		return err
	}
	kafkaCursorLag, err := p.meter.Int64ObservableGauge(
		"crypto.exchange.kafka.dispatcher.cursor.lag",
		metric.WithDescription("Trades waiting behind shard Kafka dispatch cursors."),
	)
	if err != nil {
		return err
	}
	snapshotDuration, err := p.meter.Float64ObservableGauge(
		"crypto.exchange.snapshot.last.duration.seconds",
		metric.WithDescription("Duration of the latest sharded snapshot attempt."),
	)
	if err != nil {
		return err
	}
	snapshotWALIndex, err := p.meter.Int64ObservableGauge(
		"crypto.exchange.snapshot.wal.index",
		metric.WithDescription("Minimum WAL index captured by the latest sharded snapshot."),
	)
	if err != nil {
		return err
	}
	configuredMarkets, err := p.meter.Int64ObservableGauge(
		"crypto.exchange.market.configured",
		metric.WithDescription("Configured instrument markets."),
	)
	if err != nil {
		return err
	}
	activeMarkets, err := p.meter.Int64ObservableGauge(
		"crypto.exchange.market.active",
		metric.WithDescription("Markets with at least one resting order."),
	)
	if err != nil {
		return err
	}
	totalActiveOrders, err := p.meter.Int64ObservableGauge(
		"crypto.exchange.market.orders.active.total",
		metric.WithDescription("Resting orders across all markets."),
	)
	if err != nil {
		return err
	}
	totalBidLevels, err := p.meter.Int64ObservableGauge(
		"crypto.exchange.market.depth.bid.levels.total",
		metric.WithDescription("Resting bid levels across all markets."),
	)
	if err != nil {
		return err
	}
	totalAskLevels, err := p.meter.Int64ObservableGauge(
		"crypto.exchange.market.depth.ask.levels.total",
		metric.WithDescription("Resting ask levels across all markets."),
	)
	if err != nil {
		return err
	}
	activeOrders, err := p.meter.Int64ObservableGauge(
		"crypto.exchange.market.active.orders",
		metric.WithDescription("Resting orders in a market."),
	)
	if err != nil {
		return err
	}
	bidLevels, err := p.meter.Int64ObservableGauge(
		"crypto.exchange.market.depth.bid.levels",
		metric.WithDescription("Resting bid price levels in a market."),
	)
	if err != nil {
		return err
	}
	askLevels, err := p.meter.Int64ObservableGauge(
		"crypto.exchange.market.depth.ask.levels",
		metric.WithDescription("Resting ask price levels in a market."),
	)
	if err != nil {
		return err
	}
	tradeCount, err := p.meter.Int64ObservableCounter(
		"crypto.exchange.market.trades",
		metric.WithDescription("Trades emitted by the matching core."),
	)
	if err != nil {
		return err
	}
	tradeQuantity, err := p.meter.Float64ObservableCounter(
		"crypto.exchange.market.traded.quantity",
		metric.WithDescription("Base quantity executed by the matching core."),
	)
	if err != nil {
		return err
	}

	_, err = p.meter.RegisterCallback(
		func(ctx context.Context, observer metric.Observer) error {
			snapshot := source()
			observer.ObserveInt64(inFlight, snapshot.InFlight)
			observer.ObserveInt64(ingressDepth, int64(snapshot.IngressQueueSize))
			observer.ObserveInt64(orderingDepth, int64(snapshot.OrderingQueueSize))
			observer.ObserveInt64(accepted, int64(snapshot.Accepted))
			observer.ObserveInt64(sequenced, int64(snapshot.Sequenced))
			observer.ObserveInt64(rejectedOverload, int64(snapshot.RejectedOverload))
			observer.ObserveInt64(rejectedInFlight, int64(snapshot.RejectedInFlight))
			observer.ObserveInt64(rejectedIngress, int64(snapshot.RejectedIngressFull))
			observer.ObserveInt64(walBatches, int64(snapshot.WALBatches))
			observer.ObserveInt64(walRecords, int64(snapshot.WALRecords))
			observer.ObserveInt64(walBatchMax, int64(snapshot.MaxObservedBatch))
			observer.ObserveInt64(walBatchBytesMax, int64(snapshot.MaxObservedBatchBytes))
			observer.ObserveInt64(walBase, int64(snapshot.WALBaseIndex))
			observer.ObserveInt64(walDurable, int64(snapshot.WALDurableIndex))
			observer.ObserveInt64(walLast, int64(snapshot.WALLastIndex))
			observer.ObserveInt64(accountQueueDepth, snapshot.AccountQueueDepth)
			observer.ObserveInt64(accountQueueCapacity, snapshot.AccountQueueCapacity)
			observer.ObserveInt64(accountBatches, int64(snapshot.AccountBatches))
			observer.ObserveInt64(accountCommands, int64(snapshot.AccountCommands))
			observer.ObserveInt64(accountDomainErrors, int64(snapshot.AccountDomainErrors))
			observer.ObserveInt64(accountFailedBatches, int64(snapshot.AccountFailedBatches))
			observer.ObserveInt64(accountMaxBatch, int64(snapshot.AccountMaxBatch))
			observer.ObserveFloat64(
				accountBatchDuration,
				float64(snapshot.AccountBatchDuration)/float64(time.Second),
			)
			observer.ObserveFloat64(
				accountMaxBatchDuration,
				float64(snapshot.AccountMaxBatchDuration)/float64(time.Second),
			)
			observer.ObserveInt64(accountDurableIndex, int64(snapshot.AccountDurableIndex))
			observer.ObserveInt64(accountProjectionIndex, int64(snapshot.AccountProjectionIndex))
			observer.ObserveInt64(accountProjectionLag, int64(snapshot.AccountProjectionLag))
			observer.ObserveFloat64(accountProjectionLagSeconds, snapshot.AccountProjectionLagSeconds)
			observer.ObserveInt64(accountSnapshotIndex, int64(snapshot.AccountSnapshotIndex))
			observer.ObserveInt64(
				accountUnifiedCommandIndex,
				int64(snapshot.AccountUnifiedCommandIndex),
			)
			observer.ObserveInt64(
				accountProjectionErrors,
				int64(snapshot.AccountProjectionErrors),
			)
			observer.ObserveInt64(batchPoolWorkers, snapshot.BatchPoolWorkers)
			observer.ObserveInt64(batchPoolIdleWorkers, snapshot.BatchPoolIdleWorkers)
			observer.ObserveInt64(batchPoolQueued, snapshot.BatchPoolQueued)
			observer.ObserveInt64(batchPoolPending, snapshot.BatchPoolPending)
			observer.ObserveInt64(batchPoolCapacity, snapshot.BatchPoolCapacity)
			observer.ObserveInt64(persistenceShards, int64(snapshot.PersistenceShards))
			observer.ObserveInt64(outboxBacklog, snapshot.OutboxBacklog)
			observer.ObserveInt64(
				kafkaPublishedTrades,
				int64(snapshot.KafkaPublishedTrades),
			)
			observer.ObserveInt64(
				kafkaDispatchRetries,
				int64(snapshot.KafkaDispatchRetries),
			)
			observer.ObserveInt64(kafkaCursorLag, snapshot.KafkaCursorLag)
			observer.ObserveFloat64(
				snapshotDuration,
				float64(snapshot.SnapshotLastDuration)/float64(time.Second),
			)
			observer.ObserveInt64(snapshotWALIndex, int64(snapshot.SnapshotWALIndex))
			observer.ObserveInt64(configuredMarkets, int64(snapshot.ConfiguredMarkets))
			observer.ObserveInt64(activeMarkets, int64(snapshot.ActiveMarkets))
			observer.ObserveInt64(totalActiveOrders, int64(snapshot.TotalActiveOrders))
			observer.ObserveInt64(totalBidLevels, int64(snapshot.TotalBidLevels))
			observer.ObserveInt64(totalAskLevels, int64(snapshot.TotalAskLevels))
			observer.ObserveInt64(tradeCount, int64(snapshot.TradeCount))
			observer.ObserveFloat64(tradeQuantity, snapshot.TradeQuantity)
			if snapshot.LastProgressUnix > 0 {
				p.lastProgressUnix.Store(snapshot.LastProgressUnix)
			}
			for market, metrics := range snapshot.Markets {
				attrs := metric.WithAttributes(attribute.String("market", market))
				observer.ObserveInt64(activeOrders, int64(metrics.ActiveOrders), attrs)
				observer.ObserveInt64(bidLevels, int64(metrics.BidLevels), attrs)
				observer.ObserveInt64(askLevels, int64(metrics.AskLevels), attrs)
			}
			return nil
		},
		inFlight,
		ingressDepth,
		orderingDepth,
		accepted,
		sequenced,
		rejectedOverload,
		rejectedInFlight,
		rejectedIngress,
		walBatches,
		walRecords,
		walBatchMax,
		walBatchBytesMax,
		walBase,
		walDurable,
		walLast,
		accountQueueDepth,
		accountQueueCapacity,
		accountBatches,
		accountCommands,
		accountDomainErrors,
		accountFailedBatches,
		accountMaxBatch,
		accountBatchDuration,
		accountMaxBatchDuration,
		accountDurableIndex,
		accountProjectionIndex,
		accountProjectionLag,
		accountProjectionLagSeconds,
		accountSnapshotIndex,
		accountUnifiedCommandIndex,
		accountProjectionErrors,
		batchPoolWorkers,
		batchPoolIdleWorkers,
		batchPoolQueued,
		batchPoolPending,
		batchPoolCapacity,
		persistenceShards,
		outboxBacklog,
		kafkaPublishedTrades,
		kafkaDispatchRetries,
		kafkaCursorLag,
		snapshotDuration,
		snapshotWALIndex,
		configuredMarkets,
		activeMarkets,
		totalActiveOrders,
		totalBidLevels,
		totalAskLevels,
		activeOrders,
		bidLevels,
		askLevels,
		tradeCount,
		tradeQuantity,
	)
	if err != nil {
		return fmt.Errorf("observability: register exchange metric callback: %w", err)
	}
	return nil
}

func (p *Provider) registerHealthMetrics() error {
	var err error
	p.ready, err = p.meter.Int64ObservableGauge(
		"crypto.exchange.ready",
		metric.WithDescription("Whether the process considers itself ready for traffic."),
	)
	if err != nil {
		return err
	}
	p.progressUnix, err = p.meter.Int64ObservableGauge(
		"crypto.exchange.progress.unix",
		metric.WithDescription("Unix timestamp of the most recent observed progress."),
	)
	if err != nil {
		return err
	}
	_, err = p.meter.RegisterCallback(
		func(ctx context.Context, observer metric.Observer) error {
			ready := int64(0)
			if p.runReadiness() == nil {
				ready = 1
			}
			observer.ObserveInt64(p.ready, ready)
			observer.ObserveInt64(p.progressUnix, p.lastProgressUnix.Load())
			return nil
		},
		p.ready,
		p.progressUnix,
	)
	return err
}

func (p *Provider) mux() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(p.registry, promhttp.HandlerOpts{
		EnableOpenMetrics: true,
	}))
	mux.HandleFunc("/livez", p.handleLiveness)
	mux.HandleFunc("/readyz", p.handleReadiness)
	mux.HandleFunc("/status", p.handleStatus)
	if p.config.PprofEnabled {
		mux.HandleFunc("/debug/pprof/", pprof.Index)
		mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
		mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
		mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	}
	return mux
}

func (p *Provider) handleLiveness(w http.ResponseWriter, _ *http.Request) {
	if err := p.runLiveness(); err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok\n"))
}

func (p *Provider) handleReadiness(w http.ResponseWriter, _ *http.Request) {
	if err := p.runReadiness(); err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ready\n"))
}

func (p *Provider) handleStatus(w http.ResponseWriter, _ *http.Request) {
	status := map[string]any{
		"service":        p.config.ServiceName,
		"version":        p.config.ServiceVersion,
		"environment":    environment(),
		"metrics_addr":   p.MetricsAddr(),
		"last_progress":  time.Unix(p.lastProgressUnix.Load(), 0).UTC().Format(time.RFC3339),
		"liveness_error": errorString(p.runLiveness()),
		"ready_error":    errorString(p.runReadiness()),
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(status)
}

func (p *Provider) runLiveness() error {
	p.checksMu.RLock()
	check := p.liveness
	p.checksMu.RUnlock()
	if check == nil {
		return nil
	}
	return check()
}

func (p *Provider) runReadiness() error {
	p.checksMu.RLock()
	check := p.readiness
	checksSet := p.checksSet
	p.checksMu.RUnlock()
	if !checksSet {
		return errors.New("readiness checks are not configured")
	}
	if check == nil {
		return nil
	}
	return check()
}

func (p *Provider) Shutdown(ctx context.Context) error {
	if p.metricsServer != nil {
		_ = p.metricsServer.Shutdown(ctx)
	}
	if p.tracerProvider != nil {
		_ = p.tracerProvider.Shutdown(ctx)
	}
	if p.meterProvider != nil {
		return p.meterProvider.Shutdown(ctx)
	}
	return nil
}

func environment() string {
	if value := strings.TrimSpace(os.Getenv("DEPLOY_ENV")); value != "" {
		return value
	}
	return "development"
}

func errorString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

type processCollector struct {
	cpuSeconds     *prometheus.Desc
	residentMemory *prometheus.Desc
	virtualMemory  *prometheus.Desc
	openFileDescr  *prometheus.Desc
	threads        *prometheus.Desc
}

func newProcessCollector() *processCollector {
	return &processCollector{
		cpuSeconds: prometheus.NewDesc(
			"process_cpu_seconds_total",
			"Total user and system CPU time spent in seconds.",
			nil,
			nil,
		),
		residentMemory: prometheus.NewDesc(
			"process_resident_memory_bytes",
			"Resident memory size in bytes.",
			nil,
			nil,
		),
		virtualMemory: prometheus.NewDesc(
			"process_virtual_memory_bytes",
			"Virtual memory size in bytes.",
			nil,
			nil,
		),
		openFileDescr: prometheus.NewDesc(
			"process_open_fds",
			"Number of open file descriptors.",
			nil,
			nil,
		),
		threads: prometheus.NewDesc(
			"process_threads",
			"Number of OS threads in the process.",
			nil,
			nil,
		),
	}
}

func (c *processCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.cpuSeconds
	ch <- c.residentMemory
	ch <- c.virtualMemory
	ch <- c.openFileDescr
	ch <- c.threads
}

func (c *processCollector) Collect(ch chan<- prometheus.Metric) {
	status := readProcStatus()
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err == nil {
		cpuSeconds := float64(usage.Utime.Sec+usage.Stime.Sec) +
			float64(usage.Utime.Usec+usage.Stime.Usec)/1e6
		ch <- prometheus.MustNewConstMetric(c.cpuSeconds, prometheus.CounterValue, cpuSeconds)
	}
	ch <- prometheus.MustNewConstMetric(c.residentMemory, prometheus.GaugeValue, float64(status.rssBytes))
	ch <- prometheus.MustNewConstMetric(c.virtualMemory, prometheus.GaugeValue, float64(status.virtualBytes))
	ch <- prometheus.MustNewConstMetric(c.openFileDescr, prometheus.GaugeValue, float64(status.openFDs))
	ch <- prometheus.MustNewConstMetric(c.threads, prometheus.GaugeValue, float64(status.threads))
}

type procStatus struct {
	rssBytes     int64
	virtualBytes int64
	threads      int
	openFDs      int
}

func readProcStatus() procStatus {
	var status procStatus
	content, err := os.ReadFile("/proc/self/status")
	if err == nil {
		for _, line := range strings.Split(string(content), "\n") {
			fields := strings.Fields(line)
			if len(fields) < 2 {
				continue
			}
			value, _ := strconv.ParseInt(fields[1], 10, 64)
			switch fields[0] {
			case "VmRSS:":
				status.rssBytes = value * 1024
			case "VmSize:":
				status.virtualBytes = value * 1024
			case "Threads:":
				status.threads = int(value)
			}
		}
	}
	if entries, err := os.ReadDir("/proc/self/fd"); err == nil {
		status.openFDs = len(entries)
	}
	return status
}
