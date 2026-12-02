package kafka

import (
	"context"
	"fmt"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/trade"
	kafkago "github.com/segmentio/kafka-go"
)

type EventPublisher interface {
	Publish(context.Context, []trade.Event) error
	Close() error
}

type Publisher struct {
	writer *kafkago.Writer
}

func NewPublisher(config Config) (*Publisher, error) {
	if len(config.Brokers) == 0 || config.TradeTopic == "" {
		return nil, fmt.Errorf("kafka: broker and trade topic are required")
	}
	return &Publisher{
		writer: &kafkago.Writer{
			Addr:                   kafkago.TCP(config.Brokers...),
			Topic:                  config.TradeTopic,
			Balancer:               &kafkago.Hash{},
			RequiredAcks:           kafkago.RequireAll,
			Async:                  false,
			BatchSize:              config.ConsumerBatchSize,
			BatchTimeout:           10 * time.Millisecond,
			WriteTimeout:           10 * time.Second,
			ReadTimeout:            10 * time.Second,
			MaxAttempts:            10,
			WriteBackoffMin:        50 * time.Millisecond,
			WriteBackoffMax:        time.Second,
			Compression:            kafkago.Snappy,
			AllowAutoTopicCreation: false,
		},
	}, nil
}

func (p *Publisher) Publish(ctx context.Context, events []trade.Event) error {
	if p == nil || p.writer == nil {
		return fmt.Errorf("kafka: publisher is not initialized")
	}
	if len(events) == 0 {
		return nil
	}

	messages := make([]kafkago.Message, len(events))
	for i, event := range events {
		payload, err := encodeTradeEvent(event)
		if err != nil {
			return fmt.Errorf("kafka: encode trade %d: %w", event.TradeID, err)
		}
		messages[i] = kafkago.Message{
			Key:   []byte(event.Symbol),
			Value: payload,
			Headers: []kafkago.Header{
				{Key: "content-type", Value: []byte("application/json")},
				{Key: "schema-version", Value: []byte(fmt.Sprintf("%d", event.Version))},
			},
			Time: time.UnixMicro(event.CreatedAt).UTC(),
		}
	}
	if err := p.writer.WriteMessages(ctx, messages...); err != nil {
		return fmt.Errorf("kafka: publish %d trade events: %w", len(messages), err)
	}
	return nil
}

func (p *Publisher) Close() error {
	if p == nil || p.writer == nil {
		return nil
	}
	return p.writer.Close()
}
