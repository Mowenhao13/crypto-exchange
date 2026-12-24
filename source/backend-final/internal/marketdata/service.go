package marketdata

import (
	"context"
	"sync"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/gateway/ws"
	"github.com/bytedance/sonic"
)

// Service binds one Aggregator to a single-serialization WebSocket fan-out.
type Service struct {
	aggregator *Aggregator
	publisher  *ws.Publisher[Message]
	registry   *ws.Registry
	stop       chan struct{}
	closeOnce  sync.Once
	mu         sync.Mutex
	lastError  error
}

func NewService(aggregator *Aggregator) *Service {
	if aggregator == nil {
		aggregator = NewAggregator(Options{})
	}
	s := &Service{
		aggregator: aggregator,
		publisher:  ws.NewPublisher[Message](),
		registry:   ws.NewRegistry(),
		stop:       make(chan struct{}),
	}
	s.publisher.SetMarshaler(func(message Message) ([]byte, error) {
		return sonic.Marshal(message.Wire())
	})
	return s
}

func (s *Service) Aggregator() *Aggregator { return s.aggregator }
func (s *Service) Registry() *ws.Registry  { return s.registry }

// LastError reports the last projection failure for readiness.
func (s *Service) LastError() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastError
}

// Run projects events into the aggregator and serializes each delta once.
func (s *Service) Run(ctx context.Context, stream *Stream) error {
	if stream == nil {
		return ErrStreamClosed
	}
	ch, history, closeFn, err := stream.Subscribe(4096)
	if err != nil {
		return err
	}
	defer closeFn()
	for _, event := range history {
		if err := s.apply(event); err != nil {
			s.setError(err)
			return err
		}
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.stop:
			return nil
		case event, ok := <-ch:
			if !ok {
				return nil
			}
			if err := s.apply(event); err != nil {
				s.setError(err)
				return err
			}
		}
	}
}

func (s *Service) setError(err error) {
	s.mu.Lock()
	s.lastError = err
	s.mu.Unlock()
}

func (s *Service) apply(event StreamEvent) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ApplyStreamEvent(s.aggregator, event); err != nil {
		return err
	}
	marketState, ok := s.aggregator.market(event.Market)
	if !ok {
		return ErrUnknownMarket
	}
	marketState.mu.RLock()
	ticker := marketState.state.currentTickerLocked()
	message := Message{
		Type:         MessageTypeDelta,
		Market:       event.Market,
		Sequence:     event.Sequence,
		PrevSequence: marketState.state.publishedSequence,
		Timestamp:    marketState.state.timestamp,
		PriceScale:   event.PriceScale,
		QtyScale:     event.QtyScale,
		QuoteScale:   event.QuoteScale,
		ScaleVersion: event.ScaleVersion,
		Ticker:       &ticker,
	}
	marketState.mu.RUnlock()
	_, err := s.publisher.Publish(message)
	return err
}

// Subscribe returns a bounded serialized queue for one market.
func (s *Service) Subscribe(market string, buffer int) (*ws.Subscriber, Snapshot, error) {
	// Hold the projection lock across snapshot creation and publisher
	// registration. Any event either precedes the snapshot and is included, or
	// waits and is queued after subscription; there is no silent gap.
	s.mu.Lock()
	defer s.mu.Unlock()
	snapshot, ok := s.aggregator.Snapshot(market, s.aggregator.DefaultDepth())
	if !ok {
		return nil, Snapshot{}, ErrUnknownMarket
	}
	sub, err := s.publisher.Subscribe(buffer)
	if err != nil {
		return nil, Snapshot{}, err
	}
	return sub, snapshot, nil
}

func (s *Service) Close() {
	s.closeOnce.Do(func() {
		close(s.stop)
		s.publisher.Close()
		s.registry.Shutdown(500 * time.Millisecond)
	})
}
