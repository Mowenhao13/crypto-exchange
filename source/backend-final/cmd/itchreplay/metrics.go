package main

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/otel/metric"
)

type replayMetrics struct {
	messages           metric.Int64Counter
	commands           metric.Int64Counter
	attempts           metric.Int64Counter
	overloads          metric.Int64Counter
	errors             metric.Int64Counter
	batchLatency       metric.Float64Histogram
	attemptTime        metric.Float64Histogram
	batchSize          metric.Int64Histogram
	liveOrders         metric.Int64ObservableGauge
	queueDepth         metric.Int64ObservableGauge
	poolWorkers        metric.Int64ObservableGauge
	poolIdle           metric.Int64ObservableGauge
	poolQueued         metric.Int64ObservableGauge
	poolPending        metric.Int64ObservableGauge
	poolCapacity       metric.Int64ObservableGauge
	commandRate        metric.Float64ObservableGauge
	averageCommandRate metric.Float64ObservableGauge
	activeCancelRate   metric.Float64ObservableGauge
	passiveCancelRate  metric.Float64ObservableGauge
}

func newReplayMetrics(meter metric.Meter, state *runState) (*replayMetrics, error) {
	messages, err := meter.Int64Counter(
		"crypto.exchange.itch.messages",
		metric.WithDescription("NASDAQ ITCH messages consumed by the replay adapter."),
	)
	if err != nil {
		return nil, err
	}
	commands, err := meter.Int64Counter(
		"crypto.exchange.itch.commands",
		metric.WithDescription("Exchange commands issued from ITCH messages."),
	)
	if err != nil {
		return nil, err
	}
	attempts, err := meter.Int64Counter(
		"crypto.exchange.itch.command.attempts",
		metric.WithDescription("Exchange command attempts issued before overload retries are removed."),
	)
	if err != nil {
		return nil, err
	}
	overloads, err := meter.Int64Counter(
		"crypto.exchange.itch.overload.retries",
		metric.WithDescription("Commands retried after retryable downstream overload."),
	)
	if err != nil {
		return nil, err
	}
	errorsCounter, err := meter.Int64Counter(
		"crypto.exchange.itch.errors",
		metric.WithDescription("ITCH replay command and decode errors."),
	)
	if err != nil {
		return nil, err
	}
	batchLatency, err := meter.Float64Histogram(
		"crypto.exchange.itch.batch.duration",
		metric.WithDescription("End-to-end ordered UDS batch completion latency."),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(
			0.001,
			0.005,
			0.010,
			0.025,
			0.050,
			0.100,
			0.250,
			0.500,
			1,
			2.5,
			5,
			10,
			15,
			30,
			60,
			120,
			300,
		),
	)
	if err != nil {
		return nil, err
	}
	attemptTime, err := meter.Float64Histogram(
		"crypto.exchange.itch.batch.attempt.duration",
		metric.WithDescription("Latency of each ordered UDS attempt, including attempts later retried."),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(
			0.001,
			0.005,
			0.010,
			0.025,
			0.050,
			0.100,
			0.250,
			0.500,
			1,
			2.5,
			5,
			10,
			15,
			30,
			60,
		),
	)
	if err != nil {
		return nil, err
	}
	batchSize, err := meter.Int64Histogram(
		"crypto.exchange.itch.batch.size",
		metric.WithDescription("Commands carried by one ordered UDS batch."),
	)
	if err != nil {
		return nil, err
	}
	liveOrders, err := meter.Int64ObservableGauge(
		"crypto.exchange.itch.live_orders",
		metric.WithDescription("Live exchange orders tracked by the ITCH adapter."),
	)
	if err != nil {
		return nil, err
	}
	queueDepth, err := meter.Int64ObservableGauge(
		"crypto.exchange.itch.queue.depth",
		metric.WithDescription("ITCH replay jobs waiting for UDS workers."),
	)
	if err != nil {
		return nil, err
	}
	poolWorkers, err := meter.Int64ObservableGauge(
		"crypto.exchange.itch.pool.workers",
		metric.WithDescription("Active ITCH replay workers."),
	)
	if err != nil {
		return nil, err
	}
	poolIdle, err := meter.Int64ObservableGauge(
		"crypto.exchange.itch.pool.idle.workers",
		metric.WithDescription("Idle ITCH replay workers in adaptive mode."),
	)
	if err != nil {
		return nil, err
	}
	poolQueued, err := meter.Int64ObservableGauge(
		"crypto.exchange.itch.pool.queued",
		metric.WithDescription("ITCH replay tasks waiting for a worker."),
	)
	if err != nil {
		return nil, err
	}
	poolPending, err := meter.Int64ObservableGauge(
		"crypto.exchange.itch.pool.pending",
		metric.WithDescription("Accepted stock-lane tasks not yet completed."),
	)
	if err != nil {
		return nil, err
	}
	poolCapacity, err := meter.Int64ObservableGauge(
		"crypto.exchange.itch.pool.capacity",
		metric.WithDescription("Configured ITCH replay worker capacity."),
	)
	if err != nil {
		return nil, err
	}
	commandRate, err := meter.Float64ObservableGauge(
		"crypto.exchange.itch.command.rate",
		metric.WithDescription("Current shared adaptive replay command rate per second."),
	)
	if err != nil {
		return nil, err
	}
	averageCommandRate, err := meter.Float64ObservableGauge(
		"crypto.exchange.itch.average.command.rate",
		metric.WithDescription("Run-average completed replay command rate per second."),
	)
	if err != nil {
		return nil, err
	}
	activeCancelRate, err := meter.Float64ObservableGauge(
		"crypto.exchange.itch.active.cancel.rate",
		metric.WithDescription("Run-average active ITCH cancel rate initiated by Cancel, Delete, or Replace messages."),
	)
	if err != nil {
		return nil, err
	}
	passiveCancelRate, err := meter.Float64ObservableGauge(
		"crypto.exchange.itch.passive.cancel.rate",
		metric.WithDescription("Run-average passive cancel rate caused by replay outstanding-order eviction."),
	)
	if err != nil {
		return nil, err
	}
	if _, err := meter.RegisterCallback(
		func(_ context.Context, observer metric.Observer) error {
			pool := state.replayPoolStats()
			observer.ObserveInt64(liveOrders, state.liveOrders.Load())
			observer.ObserveInt64(queueDepth, pool.QueueDepth)
			observer.ObserveInt64(poolWorkers, pool.Workers)
			observer.ObserveInt64(poolIdle, pool.Idle)
			observer.ObserveInt64(poolQueued, pool.Queued)
			observer.ObserveInt64(poolPending, pool.Pending)
			observer.ObserveInt64(poolCapacity, pool.Capacity)
			observer.ObserveFloat64(commandRate, state.currentCommandRate())
			observer.ObserveFloat64(averageCommandRate, state.averageCommandRate())
			observer.ObserveFloat64(activeCancelRate, state.activeCancelRate())
			observer.ObserveFloat64(passiveCancelRate, state.passiveCancelRate())
			return nil
		},
		liveOrders,
		queueDepth,
		poolWorkers,
		poolIdle,
		poolQueued,
		poolPending,
		poolCapacity,
		commandRate,
		averageCommandRate,
		activeCancelRate,
		passiveCancelRate,
	); err != nil {
		return nil, err
	}
	return &replayMetrics{
		messages:           messages,
		commands:           commands,
		attempts:           attempts,
		overloads:          overloads,
		errors:             errorsCounter,
		batchLatency:       batchLatency,
		attemptTime:        attemptTime,
		batchSize:          batchSize,
		liveOrders:         liveOrders,
		queueDepth:         queueDepth,
		poolWorkers:        poolWorkers,
		poolIdle:           poolIdle,
		poolQueued:         poolQueued,
		poolPending:        poolPending,
		poolCapacity:       poolCapacity,
		commandRate:        commandRate,
		averageCommandRate: averageCommandRate,
		activeCancelRate:   activeCancelRate,
		passiveCancelRate:  passiveCancelRate,
	}, nil
}

func (m *replayMetrics) recordError(ctx context.Context) {
	if m != nil {
		m.errors.Add(ctx, 1)
	}
}

func (m *replayMetrics) recordCommand(ctx context.Context, elapsed time.Duration) {
	if m == nil {
		return
	}
	m.commands.Add(ctx, 1)
	m.batchLatency.Record(ctx, elapsed.Seconds())
	m.batchSize.Record(ctx, 1)
}

func (m *replayMetrics) recordAttempt(
	ctx context.Context,
	commands int,
	elapsed time.Duration,
) {
	if m == nil {
		return
	}
	if commands > 0 {
		m.attempts.Add(ctx, int64(commands))
	}
	m.attemptTime.Record(ctx, elapsed.Seconds())
}

func (m *replayMetrics) recordOverloadRetry(ctx context.Context, commands int) {
	if m != nil && commands > 0 {
		m.overloads.Add(ctx, int64(commands))
	}
}

func (m *replayMetrics) recordBatch(ctx context.Context, commands int, elapsed time.Duration) {
	if m == nil {
		return
	}
	if commands > 0 {
		m.commands.Add(ctx, int64(commands))
	}
	m.batchLatency.Record(ctx, elapsed.Seconds())
	m.batchSize.Record(ctx, int64(commands))
}

func (m *replayMetrics) recordMessages(ctx context.Context, count int64) {
	if m != nil && count > 0 {
		m.messages.Add(ctx, count)
	}
}

func (m *replayMetrics) validate() error {
	if m == nil ||
		m.messages == nil ||
		m.commands == nil ||
		m.attempts == nil ||
		m.overloads == nil ||
		m.errors == nil ||
		m.batchLatency == nil ||
		m.attemptTime == nil ||
		m.batchSize == nil ||
		m.liveOrders == nil ||
		m.queueDepth == nil ||
		m.poolWorkers == nil ||
		m.poolIdle == nil ||
		m.poolQueued == nil ||
		m.poolPending == nil ||
		m.poolCapacity == nil ||
		m.commandRate == nil ||
		m.averageCommandRate == nil ||
		m.activeCancelRate == nil ||
		m.passiveCancelRate == nil {
		return fmt.Errorf("itch replay metrics are not initialized")
	}
	return nil
}
