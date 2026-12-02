package kafka

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/trade"
	kafkago "github.com/segmentio/kafka-go"
	"github.com/sirupsen/logrus"
)

type BatchHandler interface {
	HandleBatch(context.Context, []trade.Event) error
}

type BatchHandlerFunc func(context.Context, []trade.Event) error

func (f BatchHandlerFunc) HandleBatch(ctx context.Context, events []trade.Event) error {
	return f(ctx, events)
}

const maxConsumerRetryBackoff = 5 * time.Second

type ConsumerStats struct {
	Messages       uint64
	Handled        uint64
	HandlerRetries uint64
	DLQ            uint64
	Committed      uint64
	Lag            int64
}

type Consumer struct {
	name      string
	config    Config
	reader    *kafkago.Reader
	dlqWriter *kafkago.Writer
	lagReader *GroupLagReader
	handler   BatchHandler

	messages       uint64
	handled        uint64
	handlerRetries uint64
	dlq            uint64
	committed      uint64
	lag            int64
}

type decodedMessage struct {
	message kafkago.Message
	event   trade.Event
}

func NewConsumer(
	name string,
	config Config,
	group string,
	topic string,
	dlqTopic string,
	handler BatchHandler,
) (*Consumer, error) {
	if len(config.Brokers) == 0 || group == "" || topic == "" || dlqTopic == "" {
		return nil, fmt.Errorf("kafka: consumer broker/group/topic/DLQ are required")
	}
	if handler == nil {
		return nil, fmt.Errorf("kafka: consumer %s handler is required", name)
	}
	reader := kafkago.NewReader(kafkago.ReaderConfig{
		Brokers:                config.Brokers,
		GroupID:                group,
		Topic:                  topic,
		MinBytes:               1,
		MaxBytes:               config.ConsumerMaxBytes,
		MaxWait:                config.ConsumerBatchWait,
		CommitInterval:         0,
		StartOffset:            kafkago.FirstOffset,
		WatchPartitionChanges:  true,
		PartitionWatchInterval: 5 * time.Second,
		RebalanceTimeout:       30 * time.Second,
		SessionTimeout:         10 * time.Second,
	})
	dlqWriter := &kafkago.Writer{
		Addr:                   kafkago.TCP(config.Brokers...),
		Topic:                  dlqTopic,
		Balancer:               &kafkago.Hash{},
		RequiredAcks:           kafkago.RequireAll,
		Async:                  false,
		BatchSize:              100,
		BatchTimeout:           10 * time.Millisecond,
		WriteTimeout:           10 * time.Second,
		ReadTimeout:            10 * time.Second,
		MaxAttempts:            10,
		Compression:            kafkago.Snappy,
		AllowAutoTopicCreation: false,
	}
	lagReader, err := NewGroupLagReader(config, group, topic)
	if err != nil {
		_ = reader.Close()
		_ = dlqWriter.Close()
		return nil, err
	}
	return &Consumer{
		name:      name,
		config:    config,
		reader:    reader,
		dlqWriter: dlqWriter,
		lagReader: lagReader,
		handler:   handler,
	}, nil
}

func (c *Consumer) Run(ctx context.Context) error {
	for {
		messages, err := c.readBatch(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return err
			}
			return fmt.Errorf("kafka: consumer %s read: %w", c.name, err)
		}
		if len(messages) == 0 {
			continue
		}
		atomic.AddUint64(&c.messages, uint64(len(messages)))

		valid := make([]decodedMessage, 0, len(messages))
		for _, message := range messages {
			event, err := decodeTradeEvent(message.Value)
			if err != nil {
				if dlqErr := c.sendDLQ(ctx, message, err); dlqErr != nil {
					return dlqErr
				}
				continue
			}
			valid = append(valid, decodedMessage{message: message, event: event})
		}

		if err := c.handleValid(ctx, valid); err != nil {
			return err
		}
		if err := c.reader.CommitMessages(ctx, messages...); err != nil {
			return fmt.Errorf("kafka: consumer %s commit: %w", c.name, err)
		}
		atomic.AddUint64(&c.committed, uint64(len(messages)))
	}
}

func (c *Consumer) Stats() ConsumerStats {
	return ConsumerStats{
		Messages:       atomic.LoadUint64(&c.messages),
		Handled:        atomic.LoadUint64(&c.handled),
		HandlerRetries: atomic.LoadUint64(&c.handlerRetries),
		DLQ:            atomic.LoadUint64(&c.dlq),
		Committed:      atomic.LoadUint64(&c.committed),
		Lag:            atomic.LoadInt64(&c.lag),
	}
}

func (c *Consumer) ReadLag(ctx context.Context) (int64, error) {
	lag, err := c.lagReader.ReadLag(ctx)
	if err == nil {
		atomic.StoreInt64(&c.lag, lag)
	}
	return lag, err
}

func (c *Consumer) Close() error {
	readerErr := c.reader.Close()
	writerErr := c.dlqWriter.Close()
	lagErr := c.lagReader.Close()
	if readerErr != nil {
		return readerErr
	}
	if writerErr != nil {
		return writerErr
	}
	return lagErr
}

func (c *Consumer) readBatch(ctx context.Context) ([]kafkago.Message, error) {
	first, err := c.reader.FetchMessage(ctx)
	if err != nil {
		return nil, err
	}
	messages := []kafkago.Message{first}
	deadline := time.Now().Add(c.config.ConsumerBatchWait)

	for len(messages) < c.config.ConsumerBatchSize {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			break
		}
		fetchCtx, cancel := context.WithTimeout(ctx, remaining)
		message, err := c.reader.FetchMessage(fetchCtx)
		cancel()
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
				break
			}
			return nil, err
		}
		messages = append(messages, message)
	}
	return messages, nil
}

func (c *Consumer) handleValid(ctx context.Context, messages []decodedMessage) error {
	if len(messages) == 0 {
		return nil
	}
	events := make([]trade.Event, len(messages))
	for i, decoded := range messages {
		events[i] = decoded.event
	}
	if err := c.handleWithRetry(ctx, events); err == nil {
		atomic.AddUint64(&c.handled, uint64(len(events)))
		return nil
	}

	// Fall back to single-message handling so one poison event does not send an
	// entire healthy batch to the DLQ.
	for _, decoded := range messages {
		if err := c.handleWithRetry(ctx, []trade.Event{decoded.event}); err != nil {
			if dlqErr := c.sendDLQ(ctx, decoded.message, err); dlqErr != nil {
				return dlqErr
			}
			continue
		}
		atomic.AddUint64(&c.handled, 1)
	}
	return nil
}

func (c *Consumer) handleWithRetry(ctx context.Context, events []trade.Event) error {
	var lastErr error
	for attempt := 0; attempt <= c.config.ConsumerMaxRetries; attempt++ {
		if err := c.handler.HandleBatch(ctx, events); err == nil {
			return nil
		} else {
			lastErr = err
			if errors.Is(err, trade.ErrIdempotencyConflict) {
				return err
			}
		}
		if attempt == c.config.ConsumerMaxRetries {
			break
		}
		atomic.AddUint64(&c.handlerRetries, 1)
		delay := retryBackoff(c.config.ConsumerRetryBackoff, attempt)
		logrus.WithError(lastErr).WithFields(logrus.Fields{
			"consumer": c.name,
			"events":   len(events),
			"attempt":  attempt + 1,
			"delay":    delay,
		}).Warn("Kafka trade consumer retry")
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}
	return fmt.Errorf("kafka: consumer %s handle %d events: %w", c.name, len(events), lastErr)
}

func retryBackoff(base time.Duration, attempt int) time.Duration {
	delay := base
	for i := 0; i < attempt && delay < maxConsumerRetryBackoff; i++ {
		delay *= 2
	}
	if delay > maxConsumerRetryBackoff {
		return maxConsumerRetryBackoff
	}
	return delay
}

func (c *Consumer) sendDLQ(ctx context.Context, source kafkago.Message, cause error) error {
	headers := make([]kafkago.Header, 0, len(source.Headers)+6)
	headers = append(headers, source.Headers...)
	headers = append(headers,
		kafkago.Header{Key: "dlq-consumer", Value: []byte(c.name)},
		kafkago.Header{Key: "original-topic", Value: []byte(source.Topic)},
		kafkago.Header{Key: "original-partition", Value: []byte(strconv.Itoa(source.Partition))},
		kafkago.Header{Key: "original-offset", Value: []byte(strconv.FormatInt(source.Offset, 10))},
		kafkago.Header{Key: "failure-time", Value: []byte(time.Now().UTC().Format(time.RFC3339Nano))},
		kafkago.Header{Key: "failure-reason", Value: []byte(cause.Error())},
	)
	message := kafkago.Message{
		Key:     source.Key,
		Value:   source.Value,
		Headers: headers,
		Time:    time.Now().UTC(),
	}
	if err := c.dlqWriter.WriteMessages(ctx, message); err != nil {
		return fmt.Errorf("kafka: consumer %s write DLQ: %w", c.name, err)
	}
	atomic.AddUint64(&c.dlq, 1)
	logrus.WithError(cause).WithFields(logrus.Fields{
		"consumer":  c.name,
		"topic":     source.Topic,
		"partition": source.Partition,
		"offset":    source.Offset,
	}).Error("Trade event moved to DLQ")
	return nil
}
