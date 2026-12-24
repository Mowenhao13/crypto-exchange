package privatedata

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/funding"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/gateway/ws"
	"github.com/bytedance/sonic"
)

var (
	ErrInvalidUserID = errors.New("privatedata: user id must be positive")
	ErrHubClosed     = errors.New("privatedata: hub is closed")
)

type Options struct {
	SubscriptionBuffer int
	Now                func() time.Time
}

func (o Options) normalized() Options {
	if o.SubscriptionBuffer <= 0 {
		o.SubscriptionBuffer = DefaultSubscriptionBuffer
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	return o
}

type HubStats struct {
	Subscribers     int
	Published       uint64
	Delivered       uint64
	SlowDisconnects uint64
	TrackedUsers    int
}

type Hub struct {
	mu       sync.RWMutex
	options  Options
	closed   bool
	users    map[int64]*userState
	registry *ws.Registry

	published       uint64
	delivered       uint64
	slowDisconnects uint64
	subscribers     int64
}

type userState struct {
	mu          sync.Mutex
	sequence    uint64
	subscribers map[*Subscription]struct{}
}

type Subscription struct {
	hub      *Hub
	state    *userState
	topics   TopicSet
	messages chan Message
	frames   chan []byte
	done     chan struct{}
	closed   bool
}

func NewHub(options Options) *Hub {
	return &Hub{
		options:  options.normalized(),
		users:    make(map[int64]*userState),
		registry: ws.NewRegistry(),
	}
}

// Subscribe returns a bounded private-data subscription and the user's latest
// sequence. It must be called before upgrading a WebSocket so events cannot be
// missed between subscription and the first write.
func (h *Hub) Subscribe(
	userID int64,
	topics TopicSet,
	buffer int,
) (*Subscription, uint64, error) {
	if userID <= 0 {
		return nil, 0, ErrInvalidUserID
	}
	if topics == 0 {
		topics = TopicsAll
	}
	if buffer <= 0 {
		buffer = h.options.SubscriptionBuffer
	}
	state, err := h.getOrCreateUserState(userID)
	if err != nil {
		return nil, 0, err
	}

	subscription := &Subscription{
		hub:      h,
		state:    state,
		topics:   topics,
		messages: make(chan Message, buffer),
		frames:   make(chan []byte, buffer),
		done:     make(chan struct{}),
	}

	state.mu.Lock()
	defer state.mu.Unlock()
	h.mu.RLock()
	closed := h.closed
	h.mu.RUnlock()
	if closed {
		return nil, 0, ErrHubClosed
	}
	state.subscribers[subscription] = struct{}{}
	atomic.AddInt64(&h.subscribers, 1)
	return subscription, state.sequence, nil
}

func (h *Hub) PublishOrder(userID int64, update OrderUpdate) {
	h.publish(userID, TopicOrders, update.UpdatedAt, Message{
		Type:  MessageTypeOrder,
		Order: &update,
	})
}

func (h *Hub) PublishTrade(userID int64, update TradeUpdate) {
	h.publish(userID, TopicTrades, update.Timestamp, Message{
		Type:  MessageTypeTrade,
		Trade: &update,
	})
}

func (h *Hub) PublishBalance(balance account.BalanceSnapshot) {
	update := newBalanceMessage(balance)
	h.publish(balance.UserID, TopicBalances, balance.UpdatedAt, Message{
		Type:    MessageTypeBalance,
		Balance: &update,
	})
}

func (h *Hub) PublishWithdrawal(request funding.Request) {
	if request.Kind != funding.KindWithdrawal {
		return
	}
	update := newWithdrawalMessage(request)
	h.publish(request.UserID, TopicWithdrawals, request.UpdatedAt, Message{
		Type:       MessageTypeWithdrawal,
		Withdrawal: &update,
	})
}

func (h *Hub) publish(userID int64, topic TopicSet, timestamp int64, message Message) {
	if userID <= 0 {
		return
	}
	state, err := h.getOrCreateUserState(userID)
	if err != nil {
		return
	}

	state.mu.Lock()
	defer state.mu.Unlock()
	h.mu.RLock()
	closed := h.closed
	h.mu.RUnlock()
	if closed {
		return
	}

	state.sequence++
	message.UserID = userID
	message.Sequence = state.sequence
	if timestamp <= 0 {
		timestamp = h.options.Now().UnixMilli()
	}
	message.Timestamp = timestamp
	atomic.AddUint64(&h.published, 1)

	for subscription := range state.subscribers {
		if !subscription.topics.Contains(topic) {
			continue
		}
		if subscription.publishLocked(message) {
			atomic.AddUint64(&h.delivered, 1)
			continue
		}
		h.removeSubscriptionLocked(state, subscription)
		atomic.AddUint64(&h.slowDisconnects, 1)
	}
}

func (h *Hub) CurrentSequence(userID int64) uint64 {
	state := h.lookupUserState(userID)
	if state == nil {
		return 0
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	return state.sequence
}

func (h *Hub) Stats() HubStats {
	h.mu.RLock()
	trackedUsers := len(h.users)
	h.mu.RUnlock()
	return HubStats{
		Subscribers:     int(atomic.LoadInt64(&h.subscribers)),
		Published:       atomic.LoadUint64(&h.published),
		Delivered:       atomic.LoadUint64(&h.delivered),
		SlowDisconnects: atomic.LoadUint64(&h.slowDisconnects),
		TrackedUsers:    trackedUsers,
	}
}

// Registry exposes the shared WS connection registry for ordered shutdown.
func (h *Hub) Registry() *ws.Registry { return h.registry }

func (h *Hub) Close() {
	h.registry.Shutdown(500 * time.Millisecond)
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return
	}
	h.closed = true
	states := make([]*userState, 0, len(h.users))
	for _, state := range h.users {
		states = append(states, state)
	}
	h.mu.Unlock()

	for _, state := range states {
		state.mu.Lock()
		for subscription := range state.subscribers {
			h.removeSubscriptionLocked(state, subscription)
		}
		state.mu.Unlock()
	}
}

func (h *Hub) getOrCreateUserState(userID int64) (*userState, error) {
	h.mu.RLock()
	if h.closed {
		h.mu.RUnlock()
		return nil, ErrHubClosed
	}
	state := h.users[userID]
	h.mu.RUnlock()
	if state != nil {
		return state, nil
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil, ErrHubClosed
	}
	state = h.users[userID]
	if state == nil {
		state = &userState{subscribers: make(map[*Subscription]struct{})}
		h.users[userID] = state
	}
	return state, nil
}

func (h *Hub) lookupUserState(userID int64) *userState {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.users[userID]
}

func (h *Hub) removeSubscriptionLocked(state *userState, subscription *Subscription) {
	if subscription.closed {
		return
	}
	delete(state.subscribers, subscription)
	subscription.closed = true
	close(subscription.done)
	close(subscription.messages)
	close(subscription.frames)
	atomic.AddInt64(&h.subscribers, -1)
}

// Publish injects an already-serialized frame into this subscription's bounded
// queue. It preserves the existing close/done semantics used by the WS engine.
func (s *Subscription) Publish(frame []byte) bool {
	if s == nil {
		return false
	}
	select {
	case <-s.done:
		return false
	default:
	}
	select {
	case s.frames <- frame:
		return true
	default:
		return false
	}
}

func (s *Subscription) Frames() <-chan []byte {
	return s.frames
}

func (s *Subscription) publishLocked(message Message) bool {
	select {
	case <-s.done:
		return false
	default:
	}
	select {
	case s.messages <- message:
	default:
		return false
	}
	frame, err := sonic.Marshal(message)
	if err != nil {
		return false
	}
	select {
	case s.frames <- frame:
	default:
		// The typed queue is the compatibility/test surface; the frame queue
		// is the production path. A full frame queue is a slow consumer.
		return false
	}
	return true
}

func (s *Subscription) Messages() <-chan Message {
	return s.messages
}

func (s *Subscription) Done() <-chan struct{} {
	return s.done
}

func (s *Subscription) Close() {
	s.state.mu.Lock()
	defer s.state.mu.Unlock()
	s.hub.removeSubscriptionLocked(s.state, s)
}
