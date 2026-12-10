package clearing

import (
	"context"
	"testing"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/outbox"
)

func TestConsumerSettlesTradeAndIsIdempotent(t *testing.T) {
	accounts := account.NewService()
	consumer, err := NewConsumer(accounts)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for _, userID := range []int64{1, 2} {
		for _, currency := range []string{"ETH", "USDT"} {
			if _, err := accounts.EnsureAccount(ctx, userID, currency); err != nil {
				t.Fatal(err)
			}
			if _, err := accounts.Deposit(ctx, userID, currency, account.Amount(200_000_000)); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := accounts.Reserve(ctx, "order:1", 1, "ETH", account.Amount(100_000_000)); err != nil {
		t.Fatal(err)
	}
	if err := accounts.Reserve(ctx, "order:2", 2, "USDT", account.Amount(100_000_000)); err != nil {
		t.Fatal(err)
	}

	event := tradeEvent(1)
	duplicate := event
	duplicate.Sequence = 2
	outboxStore, err := outbox.Open(t.TempDir(), outbox.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer outboxStore.Close()
	if _, err := outboxStore.AppendBatch([]engine.Event{event, duplicate}); err != nil {
		t.Fatal(err)
	}
	processed, err := outboxStore.Drain(ctx, consumer.Handle)
	if err != nil {
		t.Fatal(err)
	}
	if processed != 2 || outboxStore.Cursor() != 2 {
		t.Fatalf("processed=%d cursor=%d", processed, outboxStore.Cursor())
	}

	buyerUSDT, err := accounts.Balance(ctx, 2, "USDT")
	if err != nil {
		t.Fatal(err)
	}
	sellerETH, err := accounts.Balance(ctx, 1, "ETH")
	if err != nil {
		t.Fatal(err)
	}
	sellerUSDT, err := accounts.Balance(ctx, 1, "USDT")
	if err != nil {
		t.Fatal(err)
	}
	buyerETH, err := accounts.Balance(ctx, 2, "ETH")
	if err != nil {
		t.Fatal(err)
	}
	assertBalance(t, buyerUSDT, 100_000_000, 0)
	assertBalance(t, sellerETH, 100_000_000, 0)
	assertBalance(t, sellerUSDT, 300_000_000, 0)
	assertBalance(t, buyerETH, 300_000_000, 0)
}

func TestConsumerIgnoresOrderStateEvents(t *testing.T) {
	consumer, err := NewConsumer(account.NewService())
	if err != nil {
		t.Fatal(err)
	}
	err = consumer.Handle(context.Background(), outbox.Record{
		Index: 1,
		Event: engine.Event{
			Sequence: 1,
			Market:   "ETH",
			Kind:     engine.EventKindOrderState,
			Order: engine.OrderStateEvent{
				Order: engine.OrderSnapshot{ID: 1, Status: engine.OrderStatusOpen},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestConsumerSkipsTradeAlreadySettledByGateway(t *testing.T) {
	event := tradeEvent(1)
	consumer, err := NewConsumer(account.NewService(), Options{
		AlreadySettled: func(reference string) bool {
			return reference == tradeSettlementReference(event)
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := consumer.Handle(context.Background(), outbox.Record{Index: 1, Event: event}); err != nil {
		t.Fatalf("already-settled trade should be skipped: %v", err)
	}
}

func TestConsumerSettlesConsecutiveTradesInOneBatch(t *testing.T) {
	ctx := context.Background()
	accounts := account.NewService()
	for _, userID := range []int64{1, 2} {
		for _, currency := range []string{"ETH", "USDT"} {
			if _, err := accounts.EnsureAccount(ctx, userID, currency); err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, err := accounts.Deposit(ctx, 1, "ETH", 1_000_000_000); err != nil {
		t.Fatal(err)
	}
	if _, err := accounts.Deposit(ctx, 2, "USDT", 1_000_000_000); err != nil {
		t.Fatal(err)
	}
	if err := accounts.Reserve(ctx, "order:1", 1, "ETH", 200_000_000); err != nil {
		t.Fatal(err)
	}
	if err := accounts.Reserve(ctx, "order:2", 2, "USDT", 200_000_000); err != nil {
		t.Fatal(err)
	}

	consumer, err := NewConsumer(accounts)
	if err != nil {
		t.Fatal(err)
	}
	first := tradeEvent(1)
	second := tradeEvent(2)
	first.Trade.Timestamp = 123
	second.Trade.Timestamp = 124
	if err := consumer.HandleBatch(ctx, []outbox.Record{
		{Index: 1, Event: first},
		{
			Index: 2,
			Event: engine.Event{
				Sequence: 2,
				Market:   "ETH",
				Kind:     engine.EventKindOrderState,
				Order: engine.OrderStateEvent{
					Order: engine.OrderSnapshot{
						ID:     1,
						UserID: 1,
						Status: engine.OrderStatusPartiallyFilled,
					},
				},
			},
		},
		{Index: 3, Event: second},
	}); err != nil {
		t.Fatal(err)
	}

	buyerUSDT, err := accounts.Balance(ctx, 2, "USDT")
	if err != nil {
		t.Fatal(err)
	}
	sellerETH, err := accounts.Balance(ctx, 1, "ETH")
	if err != nil {
		t.Fatal(err)
	}
	assertBalance(t, buyerUSDT, 800_000_000, 0)
	assertBalance(t, sellerETH, 800_000_000, 0)
}

func TestConsumerReleasesExpiredOrderReservation(t *testing.T) {
	ctx := context.Background()
	accounts := account.NewService()
	userID := int64(1)
	currency := "USDT"
	if _, err := accounts.EnsureAccount(ctx, userID, currency); err != nil {
		t.Fatal(err)
	}
	if _, err := accounts.Deposit(ctx, userID, currency, account.Amount(100)); err != nil {
		t.Fatal(err)
	}
	if err := accounts.Reserve(ctx, "order:7", userID, currency, account.Amount(60)); err != nil {
		t.Fatal(err)
	}

	consumer, err := NewConsumer(accounts)
	if err != nil {
		t.Fatal(err)
	}
	event := engine.Event{
		Sequence: 1,
		Market:   "ETH",
		Kind:     engine.EventKindOrderState,
		Order: engine.OrderStateEvent{
			Order: engine.OrderSnapshot{
				ID:                7,
				UserID:            userID,
				Size:              1,
				OriginalSize:      2,
				FilledSize:        1,
				Status:            engine.OrderStatusExpired,
				TerminationReason: engine.TerminationReasonDepthExhausted,
			},
		},
	}
	for i := 0; i < 2; i++ {
		if err := consumer.Handle(ctx, outbox.Record{Index: uint64(i + 1), Event: event}); err != nil {
			t.Fatal(err)
		}
	}

	balance, err := accounts.Balance(ctx, userID, currency)
	if err != nil {
		t.Fatal(err)
	}
	assertBalance(t, balance, 100, 0)
}

type releaseRecordingStore struct {
	*account.MemoryStore

	singleCalls int
	batchCalls  int
	batchIDs    []string
}

func (s *releaseRecordingStore) ReleaseReservation(
	ctx context.Context,
	reservationID string,
	createdAt int64,
) (account.Amount, error) {
	s.singleCalls++
	return s.MemoryStore.ReleaseReservation(ctx, reservationID, createdAt)
}

func (s *releaseRecordingStore) ReleaseReservations(
	ctx context.Context,
	reservationIDs []string,
	createdAt int64,
) ([]account.Amount, []error) {
	s.batchCalls++
	s.batchIDs = append(s.batchIDs, reservationIDs...)
	amounts := make([]account.Amount, len(reservationIDs))
	errs := make([]error, len(reservationIDs))
	for i, reservationID := range reservationIDs {
		amounts[i], errs[i] = s.MemoryStore.ReleaseReservation(
			ctx,
			reservationID,
			createdAt,
		)
	}
	return amounts, errs
}

func TestConsumerBatchesTerminalOrderReleases(t *testing.T) {
	store := &releaseRecordingStore{MemoryStore: account.NewMemoryStore()}
	consumer, err := NewConsumer(account.NewService(store))
	if err != nil {
		t.Fatal(err)
	}
	records := []outbox.Record{
		terminalOrderRecord(1, 11, engine.OrderStatusCanceled),
		terminalOrderRecord(2, 12, engine.OrderStatusExpired),
		terminalOrderRecord(3, 13, engine.OrderStatusRejected),
	}
	if err := consumer.HandleBatch(context.Background(), records); err != nil {
		t.Fatal(err)
	}
	if store.singleCalls != 0 || store.batchCalls != 1 {
		t.Fatalf("single_calls=%d batch_calls=%d", store.singleCalls, store.batchCalls)
	}
	want := []string{"order:11", "order:12", "order:13"}
	if len(store.batchIDs) != len(want) {
		t.Fatalf("batch IDs=%v want=%v", store.batchIDs, want)
	}
	for i := range want {
		if store.batchIDs[i] != want[i] {
			t.Fatalf("batch IDs=%v want=%v", store.batchIDs, want)
		}
	}
}

func TestConsumerDoesNotReleaseFilledReservationAgain(t *testing.T) {
	store := &releaseRecordingStore{MemoryStore: account.NewMemoryStore()}
	consumer, err := NewConsumer(account.NewService(store))
	if err != nil {
		t.Fatal(err)
	}
	if err := consumer.HandleBatch(context.Background(), []outbox.Record{
		terminalOrderRecord(1, 21, engine.OrderStatusFilled),
	}); err != nil {
		t.Fatal(err)
	}
	if store.singleCalls != 0 || store.batchCalls != 0 {
		t.Fatalf("filled order release calls single=%d batch=%d", store.singleCalls, store.batchCalls)
	}
}

func terminalOrderRecord(index uint64, orderID engine.OrderID, status engine.OrderStatus) outbox.Record {
	return outbox.Record{
		Index: index,
		Event: engine.Event{
			Sequence: index,
			Market:   "ETH",
			Kind:     engine.EventKindOrderState,
			Order: engine.OrderStateEvent{
				Order: engine.OrderSnapshot{
					ID:     orderID,
					Status: status,
				},
			},
		},
	}
}

func tradeEvent(sequence uint64) engine.Event {
	return engine.Event{
		Sequence:     sequence,
		Market:       "ETH",
		PriceScale:   0,
		QtyScale:     0,
		QuoteScale:   0,
		ScaleVersion: 1,
		Kind:         engine.EventKindTrade,
		Trade: engine.TradeEvent{
			TradeID: sequence + 1_000,
			AskOrder: engine.OrderSnapshot{
				ID:     1,
				UserID: 1,
				Price:  100,
				Status: engine.OrderStatusFilled,
			},
			BidOrder: engine.OrderSnapshot{
				ID:     2,
				UserID: 2,
				Price:  100,
				Status: engine.OrderStatusFilled,
				Bid:    true,
			},
			Size:       1,
			Price:      100,
			QuoteUnits: 100,
			Timestamp:  123,
		},
	}
}

func assertBalance(t *testing.T, balance account.BalanceSnapshot, available, frozen account.Amount) {
	t.Helper()
	if balance.Available != available || balance.Frozen != frozen {
		t.Fatalf(
			"balance %d %s: available=%d frozen=%d, want %d/%d",
			balance.UserID,
			balance.Currency,
			balance.Available,
			balance.Frozen,
			available,
			frozen,
		)
	}
}
