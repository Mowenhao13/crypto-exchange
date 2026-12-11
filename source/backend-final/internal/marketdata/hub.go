package marketdata

import (
	"sync"
	"sync/atomic"
)

type hub struct {
	mu               sync.RWMutex
	subscribers      map[string]map[*Subscription]struct{}
	subscriberCounts sync.Map
}

type Subscription struct {
	hub      *hub
	market   string
	messages chan Message
	dropped  uint64
}

func newHub() *hub {
	return &hub{subscribers: make(map[string]map[*Subscription]struct{})}
}

func (h *hub) subscribe(market string, buffer int) *Subscription {
	if buffer <= 0 {
		buffer = DefaultSubscriptionBuffer
	}
	subscription := &Subscription{
		hub:      h,
		market:   market,
		messages: make(chan Message, buffer),
	}

	h.mu.Lock()
	marketSubscribers := h.subscribers[market]
	if marketSubscribers == nil {
		marketSubscribers = make(map[*Subscription]struct{})
		h.subscribers[market] = marketSubscribers
	}
	marketSubscribers[subscription] = struct{}{}
	h.subscriberCount(market).Add(1)
	h.mu.Unlock()
	return subscription
}

func (h *hub) publish(market string, message Message) {
	h.mu.RLock()
	defer h.mu.RUnlock()

	for subscription := range h.subscribers[market] {
		select {
		case subscription.messages <- message:
		default:
			atomic.AddUint64(&subscription.dropped, 1)
		}
	}
}

func (h *hub) hasSubscribers(market string) bool {
	value, ok := h.subscriberCounts.Load(market)
	return ok && value.(*atomic.Int32).Load() > 0
}

func (h *hub) subscriberCount(market string) *atomic.Int32 {
	if value, ok := h.subscriberCounts.Load(market); ok {
		return value.(*atomic.Int32)
	}
	count, _ := h.subscriberCounts.LoadOrStore(market, new(atomic.Int32))
	return count.(*atomic.Int32)
}

func (h *hub) unsubscribe(subscription *Subscription) {
	h.mu.Lock()
	defer h.mu.Unlock()

	marketSubscribers := h.subscribers[subscription.market]
	if _, ok := marketSubscribers[subscription]; !ok {
		return
	}
	delete(marketSubscribers, subscription)
	if len(marketSubscribers) == 0 {
		delete(h.subscribers, subscription.market)
	}
	close(subscription.messages)
	h.subscriberCount(subscription.market).Add(-1)
}

func (s *Subscription) Messages() <-chan Message {
	return s.messages
}

func (s *Subscription) Dropped() uint64 {
	return atomic.LoadUint64(&s.dropped)
}

func (s *Subscription) Close() {
	s.hub.unsubscribe(s)
}
