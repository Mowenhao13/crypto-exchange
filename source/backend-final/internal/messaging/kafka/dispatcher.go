package kafka

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/outbox"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/trade"
	"github.com/sirupsen/logrus"
)

const (
	defaultDispatcherQueueCapacity = 4_096
	defaultDispatcherBatchSize     = 1_000
	defaultDispatcherFlushInterval = 500 * time.Millisecond
	defaultDispatcherPollInterval  = 100 * time.Millisecond
	defaultDispatcherRetryBackoff  = time.Second
	defaultDispatcherMaxRecords    = 4_096
	defaultDispatcherTruncateEvery = time.Second
)

type DispatcherOptions struct {
	CursorName string
	// AckSourceThrough also advances the outbox default cursor after durable
	// publication. This is intended for environments where the default clearing
	// consumer is disabled and Kafka acknowledgement is the only delivery path.
	AckSourceThrough bool
	QueueCapacity    int
	BatchSize        int
	MaxRecords       int
	FlushInterval    time.Duration
	PollInterval     time.Duration
	RetryBackoff     time.Duration
	TruncateInterval time.Duration
}

type DispatcherStats struct {
	PublishedTrades  uint64
	PublishedBatches uint64
	PublishRetries   uint64
	InvalidEvents    uint64
	QueueDepth       int
	Cursor           uint64
	CursorLag        uint64
}

type Dispatcher struct {
	market    string
	outbox    *outbox.Outbox
	cursor    *outbox.Cursor
	publisher EventPublisher
	options   DispatcherOptions

	publishedTrades  uint64
	publishedBatches uint64
	publishRetries   uint64
	invalidEvents    uint64
	queueDepth       int64
}

func NewDispatcher(
	market string,
	source *outbox.Outbox,
	publisher EventPublisher,
	options DispatcherOptions,
) (*Dispatcher, error) {
	if source == nil || publisher == nil {
		return nil, fmt.Errorf("kafka: dispatcher source and publisher are required")
	}
	options = normalizeDispatcherOptions(options)
	cursor, err := source.OpenCursor(options.CursorName, true)
	if err != nil {
		return nil, fmt.Errorf("kafka: open dispatcher cursor: %w", err)
	}
	return &Dispatcher{
		market:    market,
		outbox:    source,
		cursor:    cursor,
		publisher: publisher,
		options:   options,
	}, nil
}

func (d *Dispatcher) Run(ctx context.Context) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	queue := make(chan outbox.Record, d.options.QueueCapacity)
	readErr := make(chan error, 1)
	go func() {
		readErr <- d.readLoop(runCtx, queue)
	}()

	ticker := time.NewTicker(d.options.FlushInterval)
	defer ticker.Stop()

	batch := make([]outbox.Record, 0, d.options.MaxRecords)
	tradeCount := 0
	for {
		select {
		case <-runCtx.Done():
			return runCtx.Err()
		case err := <-readErr:
			if err == nil {
				if ctxErr := runCtx.Err(); ctxErr != nil {
					return ctxErr
				}
				return nil
			}
			return err
		case record := <-queue:
			atomic.StoreInt64(&d.queueDepth, int64(len(queue)))
			batch = append(batch, record)
			if record.Event.Kind == engine.EventKindTrade {
				tradeCount++
			}
			if tradeCount >= d.options.BatchSize || len(batch) >= d.options.MaxRecords {
				if err := d.flush(runCtx, batch); err != nil {
					return err
				}
				batch = batch[:0]
				tradeCount = 0
				ticker.Reset(d.options.FlushInterval)
			}
		case <-ticker.C:
			if len(batch) == 0 {
				continue
			}
			if err := d.flush(runCtx, batch); err != nil {
				return err
			}
			batch = batch[:0]
			tradeCount = 0
		}
	}
}

func (d *Dispatcher) Stats() DispatcherStats {
	cursor := d.cursor.Index()
	lag := uint64(0)
	if last, err := d.outbox.LastIndex(); err == nil && last > cursor {
		lag = last - cursor
	}
	return DispatcherStats{
		PublishedTrades:  atomic.LoadUint64(&d.publishedTrades),
		PublishedBatches: atomic.LoadUint64(&d.publishedBatches),
		PublishRetries:   atomic.LoadUint64(&d.publishRetries),
		InvalidEvents:    atomic.LoadUint64(&d.invalidEvents),
		QueueDepth:       int(atomic.LoadInt64(&d.queueDepth)),
		Cursor:           cursor,
		CursorLag:        lag,
	}
}

func (d *Dispatcher) readLoop(ctx context.Context, queue chan<- outbox.Record) error {
	for {
		records, err := d.cursor.ReadNext(ctx, 256)
		if err != nil {
			return fmt.Errorf("kafka: dispatcher read outbox: %w", err)
		}
		if len(records) == 0 {
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(d.options.PollInterval):
			}
			continue
		}

		for _, record := range records {
			select {
			case <-ctx.Done():
				return nil
			case queue <- record:
				atomic.StoreInt64(&d.queueDepth, int64(len(queue)))
			}
		}
	}
}

func (d *Dispatcher) flush(ctx context.Context, records []outbox.Record) error {
	if len(records) == 0 {
		return nil
	}
	trades := make([]trade.Event, 0, len(records))
	for _, record := range records {
		if record.Event.Kind != engine.EventKindTrade {
			continue
		}
		converted, err := trade.FromEngine(record.Event)
		if err != nil {
			atomic.AddUint64(&d.invalidEvents, 1)
			logrus.WithError(err).WithFields(logrus.Fields{
				"market":       d.market,
				"outbox_index": record.Index,
				"trade_id":     record.Event.Trade.TradeID,
			}).Error("skip invalid trade event")
			continue
		}
		trades = append(trades, converted)
	}

	if len(trades) > 0 {
		for {
			err := d.publisher.Publish(ctx, trades)
			if err == nil {
				break
			}
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return err
			}
			atomic.AddUint64(&d.publishRetries, 1)
			logrus.WithError(err).WithFields(logrus.Fields{
				"market":      d.market,
				"trades":      len(trades),
				"cursor":      d.cursor.Index(),
				"retry_delay": d.options.RetryBackoff,
			}).Error("Kafka trade dispatch failed")
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(d.options.RetryBackoff):
			}
		}
		atomic.AddUint64(&d.publishedTrades, uint64(len(trades)))
		atomic.AddUint64(&d.publishedBatches, 1)
	}

	lastIndex := records[len(records)-1].Index
	if err := d.cursor.AckThroughFast(lastIndex); err != nil {
		return fmt.Errorf("kafka: acknowledge dispatcher cursor: %w", err)
	}
	if d.options.AckSourceThrough {
		if err := d.outbox.AckThroughFast(lastIndex); err != nil {
			return fmt.Errorf("kafka: acknowledge outbox default cursor: %w", err)
		}
	}
	if err := d.outbox.TruncateConsumedThrottled(d.options.TruncateInterval); err != nil {
		return fmt.Errorf("kafka: truncate consumed outbox: %w", err)
	}
	return nil
}

func normalizeDispatcherOptions(options DispatcherOptions) DispatcherOptions {
	if options.CursorName == "" {
		options.CursorName = "kafka-trade-events"
	}
	if options.QueueCapacity <= 0 {
		options.QueueCapacity = defaultDispatcherQueueCapacity
	}
	if options.BatchSize <= 0 {
		options.BatchSize = defaultDispatcherBatchSize
	}
	if options.MaxRecords <= 0 {
		options.MaxRecords = defaultDispatcherMaxRecords
	}
	if options.MaxRecords < options.BatchSize {
		options.MaxRecords = options.BatchSize
	}
	if options.FlushInterval <= 0 {
		options.FlushInterval = defaultDispatcherFlushInterval
	}
	if options.PollInterval <= 0 {
		options.PollInterval = defaultDispatcherPollInterval
	}
	if options.RetryBackoff <= 0 {
		options.RetryBackoff = defaultDispatcherRetryBackoff
	}
	if options.TruncateInterval <= 0 {
		options.TruncateInterval = defaultDispatcherTruncateEvery
	}
	return options
}
