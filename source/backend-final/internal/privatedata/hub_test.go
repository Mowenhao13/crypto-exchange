package privatedata

import (
	"sync"
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
)

func TestHubIsolatesUsersAndTopics(t *testing.T) {
	hub := NewHub(Options{Now: func() time.Time {
		return time.UnixMilli(1_000)
	}})
	subscription, sequence, err := hub.Subscribe(1, TopicOrders, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer subscription.Close()
	if sequence != 0 {
		t.Fatalf("initial sequence = %d, want 0", sequence)
	}

	hub.PublishBalance(account.BalanceSnapshot{
		UserID:    1,
		Currency:  "USDT",
		Available: 100,
		UpdatedAt: 900,
	})
	hub.PublishOrder(1, OrderUpdate{
		OrderID:   7,
		Market:    "ETH",
		UpdatedAt: 1_001,
	})
	hub.PublishOrder(2, OrderUpdate{
		OrderID:   8,
		Market:    "ETH",
		UpdatedAt: 1_002,
	})

	message := <-subscription.Messages()
	if message.Type != MessageTypeOrder || message.Order == nil || message.Order.OrderID != 7 {
		t.Fatalf("unexpected message: %+v", message)
	}
	if message.UserID != 1 || message.Sequence != 2 {
		t.Fatalf("user/sequence = %d/%d, want 1/2", message.UserID, message.Sequence)
	}
	select {
	case extra := <-subscription.Messages():
		t.Fatalf("unexpected extra message: %+v", extra)
	default:
	}
	if got := hub.CurrentSequence(2); got != 1 {
		t.Fatalf("second user sequence = %d, want 1", got)
	}
}

func TestHubDisconnectsSlowSubscriber(t *testing.T) {
	hub := NewHub(Options{})
	subscription, _, err := hub.Subscribe(1, TopicOrders, 1)
	if err != nil {
		t.Fatal(err)
	}

	hub.PublishOrder(1, OrderUpdate{OrderID: 1})
	hub.PublishOrder(1, OrderUpdate{OrderID: 2})

	select {
	case <-subscription.Done():
	default:
		t.Fatal("slow subscriber was not disconnected")
	}
	stats := hub.Stats()
	if stats.Subscribers != 0 || stats.SlowDisconnects != 1 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
}

func TestHubConcurrentPublishAssignsContiguousSequences(t *testing.T) {
	const publishes = 512
	hub := NewHub(Options{})
	subscription, _, err := hub.Subscribe(1, TopicOrders, publishes)
	if err != nil {
		t.Fatal(err)
	}
	defer subscription.Close()

	var producers sync.WaitGroup
	producers.Add(publishes)
	for index := 0; index < publishes; index++ {
		go func(orderID engine.OrderID) {
			defer producers.Done()
			hub.PublishOrder(1, OrderUpdate{OrderID: orderID})
		}(engine.OrderID(index + 1))
	}
	producers.Wait()

	seen := make([]bool, publishes+1)
	for index := 0; index < publishes; index++ {
		message := <-subscription.Messages()
		if message.Sequence == 0 || message.Sequence > publishes {
			t.Fatalf("sequence out of range: %d", message.Sequence)
		}
		if seen[message.Sequence] {
			t.Fatalf("duplicate sequence: %d", message.Sequence)
		}
		seen[message.Sequence] = true
	}
	for sequence := uint64(1); sequence <= publishes; sequence++ {
		if !seen[sequence] {
			t.Fatalf("missing sequence: %d", sequence)
		}
	}
}

func TestHubPublishDoesNotBlockAcrossUsers(t *testing.T) {
	hub := NewHub(Options{})
	first, err := hub.getOrCreateUserState(1)
	if err != nil {
		t.Fatal(err)
	}
	first.mu.Lock()
	defer first.mu.Unlock()

	done := make(chan struct{})
	go func() {
		defer close(done)
		hub.PublishOrder(2, OrderUpdate{OrderID: 2})
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("publishing to another user was blocked by a user state lock")
	}
}

func TestProjectorSendsTradeToBothUsersWithTheirSide(t *testing.T) {
	hub := NewHub(Options{})
	buyer, _, err := hub.Subscribe(2, TopicTrades, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer buyer.Close()
	seller, _, err := hub.Subscribe(1, TopicTrades, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer seller.Close()

	projector := NewProjector(hub)
	projector.Apply(engine.Event{
		Market:   "ETH",
		Sequence: 9,
		Kind:     engine.EventKindTrade,
		Trade: engine.TradeEvent{
			TradeID: 1001,
			BidOrder: engine.OrderSnapshot{
				ID:     20,
				UserID: 2,
			},
			AskOrder: engine.OrderSnapshot{
				ID:     10,
				UserID: 1,
			},
			Size:         1,
			Price:        100,
			AggressorBid: true,
			Timestamp:    time.Now().UnixMilli(),
		},
	})

	buyerMessage := <-buyer.Messages()
	if buyerMessage.Trade == nil ||
		buyerMessage.Trade.Side != "buy" ||
		buyerMessage.Trade.LiquidityRole != "taker" ||
		buyerMessage.Trade.TradeID != "1001" {
		t.Fatalf("unexpected buyer trade: %+v", buyerMessage.Trade)
	}
	sellerMessage := <-seller.Messages()
	if sellerMessage.Trade == nil ||
		sellerMessage.Trade.Side != "sell" ||
		sellerMessage.Trade.LiquidityRole != "maker" {
		t.Fatalf("unexpected seller trade: %+v", sellerMessage.Trade)
	}
}

func TestParseTopics(t *testing.T) {
	topics, err := ParseTopics("orders,trades")
	if err != nil {
		t.Fatal(err)
	}
	if !topics.Contains(TopicOrders) || !topics.Contains(TopicTrades) ||
		topics.Contains(TopicBalances) || topics.Contains(TopicWithdrawals) {
		t.Fatalf("unexpected topics: %v", topics.Names())
	}
	if _, err := ParseTopics("orders,secrets"); err == nil {
		t.Fatal("expected invalid topic error")
	}
}

func BenchmarkHubPublishOrder(b *testing.B) {
	b.ReportAllocs()
	hub := NewHub(Options{})
	subscription, _, err := hub.Subscribe(1, TopicOrders, b.N+1)
	if err != nil {
		b.Fatal(err)
	}
	defer subscription.Close()

	b.ResetTimer()
	for index := 0; index < b.N; index++ {
		hub.PublishOrder(1, OrderUpdate{
			OrderID:   engine.OrderID(index + 1),
			Market:    "ETH",
			UpdatedAt: int64(index + 1),
		})
	}
}
