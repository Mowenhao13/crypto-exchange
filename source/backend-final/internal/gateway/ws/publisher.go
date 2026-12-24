package ws

import (
	"errors"
	"sync"
	"sync/atomic"

	"github.com/bytedance/sonic"
)

var (
	ErrPublisherClosed = errors.New("gateway/ws: publisher closed")
	ErrSlowSubscriber  = errors.New("gateway/ws: slow subscriber")
)

// Publisher owns one serialization per logical stream and fans immutable
// frames out to registered subscribers. The connection layer attaches each
// subscriber to a Client.
type Publisher[T any] struct {
	mu          sync.RWMutex
	subscribers map[*Subscriber]struct{}
	marshal     func(T) ([]byte, error)
	closed      atomic.Bool
}

// Subscriber is one bounded queue. A full queue removes the subscriber; callers
// must treat a closed Done channel as a sequence gap and force snapshot
// re-alignment.
type Subscriber struct {
	send      chan []byte
	done      chan struct{}
	closeOnce sync.Once
	onClose   func(*Subscriber)
}

func NewPublisher[T any]() *Publisher[T] {
	return &Publisher[T]{
		subscribers: make(map[*Subscriber]struct{}),
		marshal: func(value T) ([]byte, error) {
			return sonic.Marshal(value)
		},
	}
}

func (p *Publisher[T]) SetMarshaler(fn func(T) ([]byte, error)) {
	if fn == nil {
		return
	}
	p.mu.Lock()
	p.marshal = fn
	p.mu.Unlock()
}

func (p *Publisher[T]) Subscribe(buffer int) (*Subscriber, error) {
	if p == nil || p.closed.Load() {
		return nil, ErrPublisherClosed
	}
	if buffer <= 0 {
		buffer = 64
	}
	s := &Subscriber{
		send: make(chan []byte, buffer),
		done: make(chan struct{}),
	}
	s.onClose = p.remove
	p.mu.Lock()
	if p.closed.Load() {
		p.mu.Unlock()
		return nil, ErrPublisherClosed
	}
	p.subscribers[s] = struct{}{}
	p.mu.Unlock()
	return s, nil
}

// Publish serializes once and non-blockingly fans out. A full subscriber is
// closed and removed so no silent sequence gap can persist.
func (p *Publisher[T]) Publish(value T) (int, error) {
	if p == nil || p.closed.Load() {
		return 0, ErrPublisherClosed
	}
	p.mu.RLock()
	marshal := p.marshal
	p.mu.RUnlock()
	frame, err := marshal(value)
	if err != nil {
		return 0, err
	}

	p.mu.RLock()
	subscribers := make([]*Subscriber, 0, len(p.subscribers))
	for s := range p.subscribers {
		subscribers = append(subscribers, s)
	}
	p.mu.RUnlock()

	delivered := 0
	for _, s := range subscribers {
		select {
		case <-s.done:
			continue
		default:
		}
		select {
		case s.send <- frame:
			delivered++
		default:
			s.close()
		}
	}
	return delivered, nil
}

func (p *Publisher[T]) remove(s *Subscriber) {
	p.mu.Lock()
	delete(p.subscribers, s)
	p.mu.Unlock()
}

func (p *Publisher[T]) Close() {
	if p == nil || p.closed.Swap(true) {
		return
	}
	p.mu.RLock()
	subscribers := make([]*Subscriber, 0, len(p.subscribers))
	for s := range p.subscribers {
		subscribers = append(subscribers, s)
	}
	p.mu.RUnlock()
	for _, s := range subscribers {
		s.close()
	}
}

func (p *Publisher[T]) HasSubscribers() bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return len(p.subscribers) > 0
}

func (s *Subscriber) Messages() <-chan []byte { return s.send }
func (s *Subscriber) Done() <-chan struct{}   { return s.done }

func (s *Subscriber) Close() {
	if s != nil {
		s.close()
	}
}

func (s *Subscriber) close() {
	s.closeOnce.Do(func() {
		close(s.done)
		if s.onClose != nil {
			s.onClose(s)
		}
	})
}
