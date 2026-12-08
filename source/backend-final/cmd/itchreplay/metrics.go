package main

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/otel/metric"
)

type replayMetrics struct {
	messages   metric.Int64Counter
	commands   metric.Int64Counter
	errors     metric.Int64Counter
	latency    metric.Float64Histogram
	liveOrders metric.Int64ObservableGauge
	queueDepth metric.Int64ObservableGauge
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
	errorsCounter, err := meter.Int64Counter(
		"crypto.exchange.itch.errors",
		metric.WithDescription("ITCH replay command and decode errors."),
	)
	if err != nil {
		return nil, err
	}
	latency, err := meter.Float64Histogram(
		"crypto.exchange.itch.command.duration",
		metric.WithDescription("UDS command append latency."),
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
		),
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
	if _, err := meter.RegisterCallback(
		func(_ context.Context, observer metric.Observer) error {
			observer.ObserveInt64(liveOrders, state.liveOrders.Load())
			observer.ObserveInt64(queueDepth, state.queueDepth.Load())
			return nil
		},
		liveOrders,
		queueDepth,
	); err != nil {
		return nil, err
	}
	return &replayMetrics{
		messages:   messages,
		commands:   commands,
		errors:     errorsCounter,
		latency:    latency,
		liveOrders: liveOrders,
		queueDepth: queueDepth,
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
	m.latency.Record(ctx, elapsed.Seconds())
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
		m.errors == nil ||
		m.latency == nil ||
		m.liveOrders == nil ||
		m.queueDepth == nil {
		return fmt.Errorf("itch replay metrics are not initialized")
	}
	return nil
}
