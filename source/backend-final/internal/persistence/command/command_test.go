package command

import (
	"errors"
	"reflect"
	"testing"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/wal"
)

func TestCommandCodecRoundTrip(t *testing.T) {
	commands := []Command{
		{
			Kind:      KindPlaceLimit,
			Market:    "ETH-USDT",
			OrderID:   engine.OrderID(100),
			UserID:    7,
			Size:      2.5,
			Price:     10_000,
			Bid:       true,
			Timestamp: 123,
		},
		{
			Kind:      KindPlaceMarket,
			Market:    "BTC-USDT",
			OrderID:   engine.OrderID(101),
			UserID:    8,
			Size:      1.25,
			Bid:       false,
			Timestamp: 124,
		},
		{
			Kind:      KindCancel,
			Market:    "ETH-USDT",
			OrderID:   engine.OrderID(100),
			UserID:    7,
			Timestamp: 125,
		},
	}

	for _, command := range commands {
		payload, err := Encode(command)
		if err != nil {
			t.Fatal(err)
		}
		decoded, err := Decode(payload)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(decoded, command) {
			t.Fatalf("decoded %+v, want %+v", decoded, command)
		}
	}
}

func TestJournalDurableReplay(t *testing.T) {
	dir := t.TempDir()
	journal, err := Open(dir, wal.Options{})
	if err != nil {
		t.Fatal(err)
	}

	commands := []Command{
		{
			Kind:      KindPlaceLimit,
			Market:    "ETH-USDT",
			OrderID:   engine.OrderID(1),
			UserID:    10,
			Size:      3,
			Price:     9_000,
			Bid:       true,
			Timestamp: 100,
		},
		{
			Kind:      KindPlaceMarket,
			Market:    "ETH-USDT",
			OrderID:   engine.OrderID(2),
			UserID:    20,
			Size:      1,
			Bid:       false,
			Timestamp: 101,
		},
		{
			Kind:      KindCancel,
			Market:    "ETH-USDT",
			OrderID:   engine.OrderID(1),
			UserID:    10,
			Timestamp: 102,
		},
	}
	indexes, err := journal.AppendBatch(commands)
	if err != nil {
		t.Fatal(err)
	}
	assertCommandIndexes(t, indexes, []uint64{1, 2, 3})
	if err := journal.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(dir, wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()

	var replayed []Command
	if err := reopened.Replay(func(index uint64, cmd Command) error {
		if index != uint64(len(replayed)+1) {
			t.Fatalf("replay index = %d", index)
		}
		replayed = append(replayed, cmd)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(replayed, commands) {
		t.Fatalf("replayed %+v, want %+v", replayed, commands)
	}
}

func TestJournalReplaysOrderbookState(t *testing.T) {
	dir := t.TempDir()
	journal, err := Open(dir, wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	book := engine.NewOrderbook()
	commands := []Command{
		{
			Kind:      KindPlaceLimit,
			Market:    "ETH-USDT",
			OrderID:   engine.OrderID(1),
			UserID:    1,
			Size:      5,
			Price:     10_000,
			Bid:       false,
			Timestamp: 100,
		},
		{
			Kind:      KindPlaceLimit,
			Market:    "ETH-USDT",
			OrderID:   engine.OrderID(2),
			UserID:    2,
			Size:      3,
			Price:     10_000,
			Bid:       true,
			Timestamp: 101,
		},
		{
			Kind:      KindPlaceLimit,
			Market:    "ETH-USDT",
			OrderID:   engine.OrderID(3),
			UserID:    3,
			Size:      4,
			Price:     9_900,
			Bid:       true,
			Timestamp: 102,
		},
		{
			Kind:      KindPlaceMarket,
			Market:    "ETH-USDT",
			OrderID:   engine.OrderID(4),
			UserID:    1,
			Size:      1,
			Bid:       false,
			Timestamp: 103,
		},
		{
			Kind:      KindCancel,
			Market:    "ETH-USDT",
			OrderID:   engine.OrderID(3),
			UserID:    3,
			Timestamp: 104,
		},
	}
	for _, command := range commands {
		if _, err := journal.Append(command); err != nil {
			t.Fatal(err)
		}
		applyCommand(t, book, command)
	}

	before, ok := book.OpenOrder(1)
	if !ok {
		t.Fatal("expected ask to remain open")
	}
	if before.Size != 2 || book.ActiveOrderCount() != 1 {
		t.Fatalf("unexpected live state before restart: order=%+v active=%d", before, book.ActiveOrderCount())
	}
	if err := journal.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(dir, wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	recovered := engine.NewOrderbook()
	if err := reopened.ReplayOrderbooks(map[string]*engine.Orderbook{"ETH-USDT": recovered}); err != nil {
		t.Fatal(err)
	}

	after, ok := recovered.OpenOrder(1)
	if !ok {
		t.Fatal("expected replayed ask to remain open")
	}
	if after != before {
		t.Fatalf("replayed order %+v, want %+v", after, before)
	}
	if recovered.ActiveOrderCount() != book.ActiveOrderCount() {
		t.Fatalf("active orders after replay = %d, want %d", recovered.ActiveOrderCount(), book.ActiveOrderCount())
	}
}

func TestJournalRejectsInvalidCommandBeforeWrite(t *testing.T) {
	journal, err := Open(t.TempDir(), wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()

	_, err = journal.Append(Command{
		Kind:    KindPlaceLimit,
		Market:  "ETH-USDT",
		OrderID: engine.OrderID(1),
		Size:    1,
		Price:   0,
	})
	if !errors.Is(err, ErrInvalidCommand) {
		t.Fatalf("expected invalid command error, got %v", err)
	}
	last, err := journal.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	if last != 0 {
		t.Fatalf("invalid command advanced WAL index to %d", last)
	}
}

func TestJournalBatchValidationWritesNothing(t *testing.T) {
	journal, err := Open(t.TempDir(), wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()

	_, err = journal.AppendBatch([]Command{
		{
			Kind:    KindPlaceMarket,
			Market:  "ETH-USDT",
			OrderID: engine.OrderID(1),
			Size:    1,
		},
		{
			Kind:    KindPlaceLimit,
			Market:  "ETH-USDT",
			OrderID: engine.OrderID(2),
			Size:    1,
		},
	})
	if !errors.Is(err, ErrInvalidCommand) {
		t.Fatalf("expected invalid command error, got %v", err)
	}
	last, err := journal.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	if last != 0 {
		t.Fatalf("invalid batch advanced WAL index to %d", last)
	}
}

func TestCommandDecodeRejectsMalformedPayload(t *testing.T) {
	payload, err := Encode(Command{
		Kind:    KindPlaceMarket,
		Market:  "ETH-USDT",
		OrderID: engine.OrderID(1),
		Size:    1,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, malformed := range [][]byte{
		nil,
		payload[:len(payload)-1],
		append(append([]byte(nil), payload...), 0xff),
	} {
		if _, err := Decode(malformed); !errors.Is(err, ErrInvalidEncoding) {
			t.Fatalf("expected invalid encoding for %x, got %v", malformed, err)
		}
	}
}

func applyCommand(t *testing.T, book *engine.Orderbook, command Command) {
	t.Helper()
	order := engine.NewOrderWithID(
		command.OrderID,
		command.UserID,
		command.Size,
		command.Bid,
		command.Timestamp,
	)
	var err error
	switch command.Kind {
	case KindPlaceLimit:
		_, err = book.PlaceLimitOrder(command.Price, order)
	case KindPlaceMarket:
		_, err = book.PlaceMarketOrder(order)
	case KindCancel:
		err = book.CancelOrderByID(command.OrderID)
	default:
		t.Fatalf("unknown command kind %d", command.Kind)
	}
	if err != nil {
		t.Fatal(err)
	}
}

func assertCommandIndexes(t *testing.T, got, want []uint64) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("indexes %v, want %v", got, want)
	}
}
