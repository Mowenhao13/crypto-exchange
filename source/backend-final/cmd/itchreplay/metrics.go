package main

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/otel/metric"
)

type replayMetrics struct {
	messages metric.Int64Counter
	commands metric.Int64Counter
	errors   metric.Int64Counter
	latency  metric.Float64Histogram
}

func newReplayMetrics(meter metric.Meter) (*replayMetrics, error) {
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
	)
	if err != nil {
		return nil, err
	}
	return &replayMetrics{
		messages: messages,
		commands: commands,
		errors:   errorsCounter,
		latency:  latency,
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
	if m == nil || m.messages == nil || m.commands == nil || m.errors == nil || m.latency == nil {
		return fmt.Errorf("itch replay metrics are not initialized")
	}
	return nil
}
