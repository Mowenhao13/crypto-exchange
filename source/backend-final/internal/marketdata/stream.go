package marketdata

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
)

var ErrStreamClosed = errors.New("marketdata: stream closed")

// StreamEvent is the public, JSON-stable market event consumed by the
// distributed market-data service.
type StreamEvent struct {
	Epoch        uint64          `json:"epoch"`
	Sequence     uint64          `json:"sequence"`
	Market       string          `json:"market"`
	PriceScale   uint8           `json:"price_scale"`
	QtyScale     uint8           `json:"qty_scale"`
	QuoteScale   uint8           `json:"quote_scale"`
	ScaleVersion uint32          `json:"scale_version"`
	Kind         string          `json:"kind"`
	Payload      json.RawMessage `json:"payload"`
}

// Stream is the read-only, fan-out boundary between matching-core and the
// market-data service.
type Stream struct {
	mu          sync.RWMutex
	history     []StreamEvent
	subscribers map[chan StreamEvent]struct{}
	closed      atomic.Bool
	maxHistory  int
}

func NewStream() *Stream {
	return &Stream{subscribers: make(map[chan StreamEvent]struct{}), maxHistory: 65536}
}

// PublishFromEngine serializes an engine event once and fans it out.
func (s *Stream) PublishFromEngine(event engine.Event) error {
	wire, err := NewEngineEvent(event)
	if err != nil {
		return err
	}
	payload, err := json.Marshal(wire)
	if err != nil {
		return err
	}
	s.Publish(StreamEvent{
		Epoch:        event.Epoch,
		Sequence:     event.Sequence,
		Market:       event.Market,
		PriceScale:   event.PriceScale,
		QtyScale:     event.QtyScale,
		QuoteScale:   event.QuoteScale,
		ScaleVersion: event.ScaleVersion,
		Kind:         event.Kind.String(),
		Payload:      payload,
	})
	return nil
}

// FirstSequence returns the oldest sequence retained in catch-up history.
func (s *Stream) FirstSequence() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if len(s.history) == 0 {
		return 0
	}
	return s.history[0].Sequence
}

func (s *Stream) Publish(event StreamEvent) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed.Load() {
		return
	}
	event.Payload = append(json.RawMessage(nil), event.Payload...)
	s.history = append(s.history, event)
	if len(s.history) > s.maxHistory {
		copy(s.history, s.history[len(s.history)-s.maxHistory:])
		s.history = s.history[:s.maxHistory]
	}
	for ch := range s.subscribers {
		select {
		case ch <- event:
		default:
		}
	}
}

// Subscribe returns a snapshot at the subscription boundary and a live channel.
// Applying the snapshot first then the channel yields no gap.
func (s *Stream) Subscribe(buffer int) (<-chan StreamEvent, []StreamEvent, func(), error) {
	if s == nil {
		return nil, nil, nil, ErrStreamClosed
	}
	if buffer <= 0 {
		buffer = 4096
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed.Load() {
		return nil, nil, nil, ErrStreamClosed
	}
	ch := make(chan StreamEvent, buffer)
	s.subscribers[ch] = struct{}{}
	snapshot := make([]StreamEvent, len(s.history))
	copy(snapshot, s.history)
	closeFn := func() {
		s.mu.Lock()
		if _, ok := s.subscribers[ch]; ok {
			delete(s.subscribers, ch)
			close(ch)
		}
		s.mu.Unlock()
	}
	return ch, snapshot, closeFn, nil
}

func (s *Stream) Close() {
	if s == nil {
		return
	}
	s.mu.Lock()
	if s.closed.Swap(true) {
		s.mu.Unlock()
		return
	}
	for ch := range s.subscribers {
		close(ch)
		delete(s.subscribers, ch)
	}
	s.mu.Unlock()
}

// Consume applies stream events to an aggregator until ctx is cancelled.
func Consume(ctx context.Context, stream *Stream, aggregator *Aggregator) error {
	if stream == nil || aggregator == nil {
		return fmt.Errorf("marketdata: stream and aggregator are required")
	}
	ch, history, closeFn, err := stream.Subscribe(4096)
	if err != nil {
		return err
	}
	defer closeFn()
	for _, event := range history {
		if err := ApplyStreamEvent(aggregator, event); err != nil {
			return err
		}
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case event, ok := <-ch:
			if !ok {
				return nil
			}
			if err := ApplyStreamEvent(aggregator, event); err != nil {
				return err
			}
		}
	}
}

// ApplyStreamEvent decodes the canonical payload and applies it to the
// in-memory projection.
func ApplyStreamEvent(aggregator *Aggregator, event StreamEvent) error {
	if aggregator == nil || event.Market == "" || event.Sequence == 0 || len(event.Payload) == 0 {
		return fmt.Errorf("marketdata: invalid stream event")
	}
	var payload EngineEvent
	if err := json.Unmarshal(event.Payload, &payload); err != nil {
		return fmt.Errorf("marketdata: decode event: %w", err)
	}
	engineEvent, err := payload.Engine()
	if err != nil {
		return err
	}
	if engineEvent.Market != event.Market || engineEvent.Sequence != event.Sequence {
		return fmt.Errorf("marketdata: stream envelope mismatch")
	}
	_, err = aggregator.Apply(engineEvent)
	return err
}

// EngineEvent is the JSON wire representation of engine.Event.
type EngineEvent struct {
	Epoch        uint64          `json:"epoch,omitempty"`
	Sequence     uint64          `json:"sequence"`
	Market       string          `json:"market"`
	PriceScale   uint8           `json:"price_scale"`
	QtyScale     uint8           `json:"qty_scale"`
	QuoteScale   uint8           `json:"quote_scale"`
	ScaleVersion uint32          `json:"scale_version"`
	Kind         string          `json:"kind"`
	Order        json.RawMessage `json:"order,omitempty"`
	Trade        json.RawMessage `json:"trade,omitempty"`
}

// NewEngineEvent converts an engine.Event to its public wire form.
func NewEngineEvent(event engine.Event) (EngineEvent, error) {
	order, err := json.Marshal(event.Order)
	if err != nil {
		return EngineEvent{}, err
	}
	trade, err := json.Marshal(event.Trade)
	if err != nil {
		return EngineEvent{}, err
	}
	return EngineEvent{
		Epoch:        event.Epoch,
		Sequence:     event.Sequence,
		Market:       event.Market,
		PriceScale:   event.PriceScale,
		QtyScale:     event.QtyScale,
		QuoteScale:   event.QuoteScale,
		ScaleVersion: event.ScaleVersion,
		Kind:         event.Kind.String(),
		Order:        order,
		Trade:        trade,
	}, nil
}

func (e EngineEvent) Engine() (engine.Event, error) {
	kind := engine.EventKind(0)
	switch e.Kind {
	case engine.EventKindOrderState.String():
		kind = engine.EventKindOrderState
	case engine.EventKindTrade.String():
		kind = engine.EventKindTrade
	default:
		return engine.Event{}, fmt.Errorf("marketdata: unsupported event kind %q", e.Kind)
	}
	var (
		order engine.OrderStateEvent
		trade engine.TradeEvent
	)
	if e.Kind == engine.EventKindOrderState.String() {
		if err := json.Unmarshal(e.Order, &order); err != nil {
			return engine.Event{}, fmt.Errorf("marketdata: decode order event: %w", err)
		}
	} else if err := json.Unmarshal(e.Trade, &trade); err != nil {
		return engine.Event{}, fmt.Errorf("marketdata: decode trade event: %w", err)
	}
	return engine.Event{
		Epoch:        e.Epoch,
		Sequence:     e.Sequence,
		Market:       e.Market,
		PriceScale:   e.PriceScale,
		QtyScale:     e.QtyScale,
		QuoteScale:   e.QuoteScale,
		ScaleVersion: e.ScaleVersion,
		Kind:         kind,
		Order:        order,
		Trade:        trade,
	}, nil
}
