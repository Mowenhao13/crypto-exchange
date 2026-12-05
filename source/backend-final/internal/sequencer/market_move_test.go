package sequencer

import (
	"testing"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/command"
)

func TestApplyCommandMove(t *testing.T) {
	book := engine.NewOrderbook()
	_, err := applyCommand(book, command.Command{
		Kind:      command.KindPlaceLimit,
		Market:    "ETH-USDT",
		OrderID:   1,
		UserID:    7,
		Size:      3,
		Price:     100,
		Bid:       true,
		Timestamp: 10,
	})
	if err != nil {
		t.Fatal(err)
	}

	_, err = applyCommand(book, command.Command{
		Kind:      command.KindMove,
		Market:    "ETH-USDT",
		OrderID:   1,
		UserID:    7,
		Size:      5,
		Price:     101,
		Bid:       true,
		Timestamp: 11,
	})
	if err != nil {
		t.Fatal(err)
	}

	moved, ok := book.OpenOrder(1)
	if !ok {
		t.Fatal("moved order is not open")
	}
	if moved.Price != 101 || moved.Size != 5 || moved.Timestamp != 11 {
		t.Fatalf("unexpected moved order: %+v", moved)
	}
	if book.ActiveOrderCount() != 1 || book.BidLevelCount() != 1 {
		t.Fatalf(
			"unexpected book index state: active=%d bid-levels=%d",
			book.ActiveOrderCount(),
			book.BidLevelCount(),
		)
	}
}
