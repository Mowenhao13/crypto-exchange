package command

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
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
			Size:      250_000_000,
			Price:     10_000,
			Bid:       true,
			Timestamp: 123,
		},
		{
			Kind:      KindPlaceMarket,
			Market:    "BTC-USDT",
			OrderID:   engine.OrderID(101),
			UserID:    8,
			Size:      125_000_000,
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
		{
			Kind:         KindMove,
			Market:       "ETH-USDT",
			OrderID:      engine.OrderID(101),
			UserID:       8,
			Size:         150_000_000,
			Price:        10_100,
			Bid:          true,
			Timestamp:    126,
			QuantityUnit: engine.QuantityUnitBase,
			TimeInForce:  engine.TimeInForceGTC,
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
		want := command.normalizedScaleMetadata()
		if !reflect.DeepEqual(decoded, want) {
			t.Fatalf("decoded %+v, want %+v", decoded, want)
		}
	}
}

func TestTransactionCodecRoundTrip(t *testing.T) {
	cmd := Command{
		Kind:         KindPlaceLimit,
		Market:       "AAPL-USDT",
		OrderID:      engine.OrderID(42),
		UserID:       7,
		Size:         10_000_000_000,
		Price:        1_000_000,
		Bid:          true,
		Timestamp:    123,
		QuantityUnit: engine.QuantityUnitBase,
		TimeInForce:  engine.TimeInForceGTC,
		PriceScale:   8,
		QtyScale:     8,
		QuoteScale:   6,
		ScaleVersion: 1,
	}
	tx := Transaction{
		Command: cmd,
		Reservation: &ReservationEffect{
			ReservationID: "order:42",
			UserID:        7,
			Currency:      "USDT",
			Amount:        10_000_000,
			CreatedAt:     456,
		},
	}
	payload, err := EncodeTransaction(tx)
	if err != nil {
		t.Fatal(err)
	}
	if !IsTransaction(payload) {
		t.Fatal("transaction envelope was not detected")
	}
	decoded, err := DecodeTransaction(payload)
	if err != nil {
		t.Fatal(err)
	}
	tx.Command = cmd.normalizedScaleMetadata()
	if !reflect.DeepEqual(decoded, tx) {
		t.Fatalf("decoded %+v, want %+v", decoded, tx)
	}
	commandOnly, err := Decode(payload)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(commandOnly, tx.Command) {
		t.Fatalf("decoded command %+v, want %+v", commandOnly, tx.Command)
	}
}

func TestAccountOnlyTransactionCodecRoundTrip(t *testing.T) {
	effects := []byte(`[{"version":1,"kind":3,"reference":"deposit-1","user_id":7,"currency":"USDT","amount":100,"created_at":123}]`)
	tx := Transaction{AccountEffects: effects}

	payload, err := EncodeTransaction(tx)
	if err != nil {
		t.Fatal(err)
	}
	if !IsTransaction(payload) || !IsAccountOnlyTransaction(tx) {
		t.Fatal("account-only transaction envelope was not detected")
	}
	decoded, err := DecodeTransaction(payload)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(decoded, tx) {
		t.Fatalf("decoded %+v, want %+v", decoded, tx)
	}
	if _, err := Decode(payload); !errors.Is(err, ErrInvalidCommand) {
		t.Fatalf("Decode(account-only) error=%v, want %v", err, ErrInvalidCommand)
	}
}

func TestTransactionCodecRejectsMixedAccountAndMatchingEffects(t *testing.T) {
	_, err := EncodeTransaction(Transaction{
		Command: Command{
			Kind:      KindCancel,
			Market:    "BTC-USDT",
			OrderID:   1,
			UserID:    7,
			Timestamp: 123,
		},
		AccountEffects: []byte(`[{"version":1,"kind":3}]`),
	})
	if !errors.Is(err, ErrInvalidCommand) {
		t.Fatalf("EncodeTransaction error=%v, want %v", err, ErrInvalidCommand)
	}
}

func TestAppendEncodeReusesBufferWithoutChangingPayload(t *testing.T) {
	first := Command{
		Kind:      KindPlaceLimit,
		Market:    "ETH-USDT",
		OrderID:   1,
		UserID:    7,
		Size:      250_000_000,
		Price:     10_000,
		Bid:       true,
		Timestamp: 123,
	}
	second := Command{
		Kind:      KindCancel,
		Market:    "BTC-USDT",
		OrderID:   1,
		UserID:    7,
		Timestamp: 124,
	}

	firstSize, err := EncodedSize(first)
	if err != nil {
		t.Fatal(err)
	}
	buffer, err := AppendEncode(nil, first)
	if err != nil {
		t.Fatal(err)
	}
	if len(buffer) != firstSize {
		t.Fatalf("encoded size = %d, want %d", len(buffer), firstSize)
	}
	firstPayload := buffer[:firstSize:firstSize]

	buffer, err = AppendEncode(buffer, second)
	if err != nil {
		t.Fatal(err)
	}
	decodedFirst, err := Decode(firstPayload)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(decodedFirst, first.normalizedScaleMetadata()) {
		t.Fatalf("first payload changed: %+v, want %+v", decodedFirst, first.normalizedScaleMetadata())
	}
	decodedSecond, err := Decode(buffer[firstSize:])
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(decodedSecond, second.normalizedScaleMetadata()) {
		t.Fatalf("second payload = %+v, want %+v", decodedSecond, second.normalizedScaleMetadata())
	}
}

func TestIngressCommandMayDeferTimestampAssignment(t *testing.T) {
	command := Command{
		Kind:      KindPlaceLimit,
		Market:    "ETH-USDT",
		OrderID:   engine.OrderID(1),
		UserID:    7,
		Size:      1,
		Price:     10_000,
		Bid:       true,
		Timestamp: 0,
	}
	if err := command.ValidateIngress(); err != nil {
		t.Fatalf("ingress validation failed: %v", err)
	}
	if err := command.Validate(); !errors.Is(err, ErrInvalidCommand) {
		t.Fatalf("durable validation should require timestamp, got %v", err)
	}
	if _, err := Encode(command); !errors.Is(err, ErrInvalidCommand) {
		t.Fatalf("durable encoding should require timestamp, got %v", err)
	}

	payload, err := EncodeIngress(command)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeIngress(payload)
	if err != nil {
		t.Fatal(err)
	}
	if decoded.Timestamp != 0 {
		t.Fatalf("ingress timestamp = %d, want 0", decoded.Timestamp)
	}
	if _, err := Decode(payload); !errors.Is(err, ErrInvalidEncoding) {
		t.Fatalf("durable decoding should reject an unassigned timestamp, got %v", err)
	}
}

func TestMoveCommandValidation(t *testing.T) {
	valid := Command{
		Kind:         KindMove,
		Market:       "ETH-USDT",
		OrderID:      1,
		UserID:       7,
		Size:         2,
		Price:        10_100,
		Bid:          true,
		Timestamp:    123,
		QuantityUnit: engine.QuantityUnitBase,
		TimeInForce:  engine.TimeInForceGTC,
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid move rejected: %v", err)
	}

	tests := []struct {
		name   string
		mutate func(*Command)
	}{
		{name: "zero-size", mutate: func(cmd *Command) { cmd.Size = 0 }},
		{name: "zero-price", mutate: func(cmd *Command) { cmd.Price = 0 }},
		{name: "quote-unit", mutate: func(cmd *Command) { cmd.QuantityUnit = engine.QuantityUnitQuote }},
		{name: "ioc", mutate: func(cmd *Command) { cmd.TimeInForce = engine.TimeInForceIOC }},
		{name: "protection-price", mutate: func(cmd *Command) { cmd.ProtectionPrice = 1 }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cmd := valid
			test.mutate(&cmd)
			if err := cmd.Validate(); !errors.Is(err, ErrInvalidCommand) {
				t.Fatalf("validation error = %v, want ErrInvalidCommand", err)
			}
		})
	}
}

func TestCommandDecodeV1AppliesDefaultOrderTerms(t *testing.T) {
	market := "ETH-USDT"
	payload := make([]byte, commandFixedSizeV1+len(market))
	payload[0] = commandVersionV1
	payload[1] = byte(KindPlaceMarket)
	binary.LittleEndian.PutUint16(payload[2:4], uint16(len(market)))
	binary.LittleEndian.PutUint64(payload[4:12], 100)
	binary.LittleEndian.PutUint64(payload[12:20], 7)
	binary.LittleEndian.PutUint64(payload[20:28], math.Float64bits(2))
	binary.LittleEndian.PutUint64(payload[37:45], 123)
	copy(payload[45:], market)

	decoded, err := Decode(payload)
	if err != nil {
		t.Fatal(err)
	}
	assertCommandTerms(t, decoded)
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
	commands = normalizedCommands(commands)
	indexes, err := appendCommandBatch(
		context.Background(),
		journal,
		commands,
		BatchOptions{},
	)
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
			Kind:         KindMove,
			Market:       "ETH-USDT",
			OrderID:      engine.OrderID(3),
			UserID:       3,
			Size:         4,
			Price:        9_800,
			Bid:          true,
			Timestamp:    104,
			QuantityUnit: engine.QuantityUnitBase,
			TimeInForce:  engine.TimeInForceGTC,
		},
		{
			Kind:      KindCancel,
			Market:    "ETH-USDT",
			OrderID:   engine.OrderID(3),
			UserID:    3,
			Timestamp: 105,
		},
	}
	commands = normalizedCommands(commands)
	for _, command := range commands {
		if _, err := appendCommand(context.Background(), journal, command); err != nil {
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

	fastRecovered := engine.NewOrderbook()
	if err := reopened.ReplayOrderbooksFastFrom(
		0,
		map[string]*engine.Orderbook{"ETH-USDT": fastRecovered},
		2,
	); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(fastRecovered.Snapshot(), recovered.Snapshot()) {
		t.Fatal("fast replay produced a different orderbook")
	}
}

func TestJournalReplayIsDeterministicForLimitMarketLifecycle(t *testing.T) {
	const unit = 100_000_000
	dir := t.TempDir()
	journal, err := Open(dir, wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	originalQueue := engine.NewEventQueue(256)
	original := engine.NewOrderbookWithEventQueue("ETH-USDT", originalQueue)
	commands := []Command{
		{
			Kind:      KindPlaceLimit,
			Market:    "ETH-USDT",
			OrderID:   1,
			UserID:    10,
			Size:      unit,
			Price:     100 * unit,
			Bid:       false,
			Timestamp: 100,
		},
		{
			Kind:      KindPlaceLimit,
			Market:    "ETH-USDT",
			OrderID:   2,
			UserID:    11,
			Size:      2 * unit,
			Price:     110 * unit,
			Bid:       false,
			Timestamp: 101,
		},
		{
			Kind:        KindPlaceLimit,
			Market:      "ETH-USDT",
			OrderID:     3,
			UserID:      20,
			Size:        unit,
			Price:       100 * unit,
			Bid:         true,
			Timestamp:   102,
			TimeInForce: engine.TimeInForceIOC,
		},
		{
			Kind:        KindPlaceLimit,
			Market:      "ETH-USDT",
			OrderID:     4,
			UserID:      21,
			Size:        2 * unit,
			Price:       109 * unit,
			Bid:         true,
			Timestamp:   103,
			TimeInForce: engine.TimeInForceFOK,
		},
		{
			Kind:            KindPlaceMarket,
			Market:          "ETH-USDT",
			OrderID:         5,
			UserID:          22,
			Size:            150_000_000,
			Bid:             true,
			Timestamp:       104,
			QuantityUnit:    engine.QuantityUnitQuote,
			TimeInForce:     engine.TimeInForceIOC,
			ProtectionPrice: 115 * unit,
		},
		{
			Kind:      KindPlaceLimit,
			Market:    "ETH-USDT",
			OrderID:   6,
			UserID:    30,
			Size:      unit,
			Price:     120 * unit,
			Bid:       false,
			Timestamp: 105,
		},
		{
			Kind:         KindMove,
			Market:       "ETH-USDT",
			OrderID:      6,
			UserID:       30,
			Size:         2 * unit,
			Price:        121 * unit,
			Bid:          false,
			Timestamp:    106,
			QuantityUnit: engine.QuantityUnitBase,
			TimeInForce:  engine.TimeInForceGTC,
		},
		{
			Kind:         KindMove,
			Market:       "ETH-USDT",
			OrderID:      6,
			UserID:       30,
			Size:         2 * unit,
			Price:        121 * unit,
			Bid:          false,
			Timestamp:    107,
			QuantityUnit: engine.QuantityUnitBase,
			TimeInForce:  engine.TimeInForceGTC,
		},
		{
			Kind:      KindCancel,
			Market:    "ETH-USDT",
			OrderID:   6,
			UserID:    30,
			Timestamp: 108,
		},
	}
	commands = normalizedCommands(commands)
	for _, cmd := range commands {
		if _, err := appendCommand(context.Background(), journal, cmd); err != nil {
			t.Fatal(err)
		}
		applyCommand(t, original, cmd)
	}
	originalEvents := drainEngineEvents(originalQueue)
	if len(originalEvents) == 0 {
		t.Fatal("expected original matching events")
	}
	if err := journal.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(dir, wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	replayQueue := engine.NewEventQueue(256)
	replayed := engine.NewOrderbookWithEventQueue("ETH-USDT", replayQueue)
	if err := reopened.ReplayMarketFrom(1, "ETH-USDT", replayed, nil); err != nil {
		t.Fatal(err)
	}
	replayedEvents := drainEngineEvents(replayQueue)

	if !reflect.DeepEqual(replayed.Snapshot(), original.Snapshot()) {
		t.Fatalf("replayed snapshot mismatch")
	}
	if !reflect.DeepEqual(replayedEvents, originalEvents) {
		t.Fatalf("replayed events mismatch")
	}

	fastQueue := engine.NewEventQueue(256)
	fastReplayed := engine.NewOrderbookWithEventQueue("ETH-USDT", fastQueue)
	if err := reopened.ReplayOrderbooksFastFrom(
		1,
		map[string]*engine.Orderbook{"ETH-USDT": fastReplayed},
		2,
	); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(fastReplayed.Snapshot(), original.Snapshot()) {
		t.Fatal("fast replay snapshot mismatch")
	}
	if fastEvents := drainEngineEvents(fastQueue); !reflect.DeepEqual(fastEvents, originalEvents) {
		t.Fatal("fast replay events mismatch")
	}
}

func TestJournalRejectsInvalidCommandBeforeWrite(t *testing.T) {
	journal, err := Open(t.TempDir(), wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()

	_, err = appendCommand(context.Background(), journal, Command{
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

func TestCommandRejectsUnsupportedOrderTerms(t *testing.T) {
	tests := []Command{
		{
			Kind:         KindPlaceMarket,
			Market:       "ETH-USDT",
			OrderID:      1,
			Size:         1,
			Timestamp:    1,
			QuantityUnit: engine.QuantityUnitQuote,
		},
		{
			Kind:         KindPlaceLimit,
			Market:       "ETH-USDT",
			OrderID:      2,
			Size:         1,
			Price:        100,
			Timestamp:    1,
			QuantityUnit: engine.QuantityUnitQuote,
		},
		{
			Kind:        KindPlaceMarket,
			Market:      "ETH-USDT",
			OrderID:     3,
			Size:        1,
			Timestamp:   1,
			TimeInForce: engine.TimeInForceGTC,
		},
	}
	for _, command := range tests {
		if err := command.Validate(); !errors.Is(err, ErrInvalidCommand) {
			t.Fatalf("expected unsupported terms rejection for %+v, got %v", command, err)
		}
	}

	valid := []Command{
		{
			Kind:         KindPlaceMarket,
			Market:       "ETH-USDT",
			OrderID:      4,
			Size:         100,
			Bid:          true,
			Timestamp:    1,
			QuantityUnit: engine.QuantityUnitQuote,
			TimeInForce:  engine.TimeInForceIOC,
		},
		{
			Kind:        KindPlaceLimit,
			Market:      "ETH-USDT",
			OrderID:     5,
			Size:        1,
			Price:       100,
			Timestamp:   1,
			TimeInForce: engine.TimeInForceFOK,
		},
	}
	for _, command := range valid {
		if err := command.Validate(); err != nil {
			t.Fatalf("expected valid terms for %+v: %v", command, err)
		}
	}
}

func TestJournalBatchValidationWritesNothing(t *testing.T) {
	journal, err := Open(t.TempDir(), wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()

	_, err = appendCommandBatch(context.Background(), journal, []Command{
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
	}, BatchOptions{})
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

func TestJournalParallelEncodingPreservesBatchOrder(t *testing.T) {
	dir := t.TempDir()
	journal, err := Open(dir, wal.Options{})
	if err != nil {
		t.Fatal(err)
	}

	commands := make([]Command, 513)
	for i := range commands {
		commands[i] = Command{
			Kind:      KindPlaceLimit,
			Market:    fmt.Sprintf("S-%03d", i%17),
			OrderID:   engine.OrderID(i + 1),
			UserID:    int64(i%31 + 1),
			Size:      engine.QtyLots(i%9 + 1),
			Price:     engine.PriceTicks(10_000 + i%101),
			Bid:       i%2 == 0,
			Timestamp: int64(i + 1),
		}
	}
	commands = normalizedCommands(commands)
	indexes, err := appendCommandBatch(
		context.Background(),
		journal,
		commands,
		BatchOptions{EncodeShards: 4},
	)
	if err != nil {
		t.Fatal(err)
	}
	for i, index := range indexes {
		if index != uint64(i+1) {
			t.Fatalf("index[%d] = %d, want %d", i, index, i+1)
		}
	}
	if err := journal.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(dir, wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()

	var replayed []Command
	if err := reopened.Replay(func(_ uint64, command Command) error {
		replayed = append(replayed, command)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(replayed, commands) {
		t.Fatal("parallel encoding changed WAL command order or content")
	}
}

func TestJournalParallelEncodingValidationWritesNothing(t *testing.T) {
	journal, err := Open(t.TempDir(), wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()

	commands := make([]Command, 128)
	for i := range commands {
		commands[i] = Command{
			Kind:      KindCancel,
			Market:    "ETH-USDT",
			OrderID:   engine.OrderID(i + 1),
			Timestamp: int64(i + 1),
		}
	}
	commands[97].Timestamp = 0
	if _, err := appendCommandBatch(
		context.Background(),
		journal,
		commands,
		BatchOptions{EncodeShards: 4},
	); !errors.Is(err, ErrInvalidCommand) {
		t.Fatalf("expected invalid command error, got %v", err)
	}
	last, err := journal.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	if last != 0 {
		t.Fatalf("invalid parallel batch advanced WAL index to %d", last)
	}
}

func BenchmarkEncodeCommandBatchShards(b *testing.B) {
	commands := make([]Command, 4_096)
	for i := range commands {
		commands[i] = Command{
			Kind:         KindPlaceLimit,
			Market:       fmt.Sprintf("SYMBOL-%05d", i%997),
			OrderID:      engine.OrderID(i + 1),
			UserID:       int64(i%10_000 + 1),
			Size:         engine.QtyLots(i%100 + 1),
			Price:        engine.PriceTicks(10_000 + i%1_000),
			Bid:          i%2 == 0,
			Timestamp:    int64(i + 1),
			QuantityUnit: engine.QuantityUnitBase,
			TimeInForce:  engine.TimeInForceGTC,
		}
	}

	b.Run("legacy-per-command-allocation", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			payloads := make([][]byte, len(commands))
			for j, command := range commands {
				payload, err := Encode(command)
				if err != nil {
					b.Fatal(err)
				}
				payloads[j] = payload
			}
			if len(payloads) != len(commands) {
				b.Fatalf("payloads = %d, want %d", len(payloads), len(commands))
			}
		}
	})

	for _, shards := range []int{1, 2, 4, 8} {
		b.Run(fmt.Sprintf("shards-%d", shards), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				payloads, buffers, err := encodeCommandBatch(commands, shards)
				if err != nil {
					b.Fatal(err)
				}
				if len(payloads) != len(commands) {
					b.Fatalf("payloads = %d, want %d", len(payloads), len(commands))
				}
				releaseEncodeBuffers(buffers)
			}
		})
	}
}

func TestCommandDecodeRejectsMalformedPayload(t *testing.T) {
	payload, err := Encode(Command{
		Kind:      KindPlaceMarket,
		Market:    "ETH-USDT",
		OrderID:   engine.OrderID(1),
		UserID:    1,
		Size:      1,
		Timestamp: 1,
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

func appendCommand(ctx context.Context, journal *Journal, command Command) (uint64, error) {
	future, err := journal.Append(ctx, command)
	if err != nil {
		return 0, err
	}
	indexes, err := future.Wait(ctx)
	if err != nil {
		return 0, err
	}
	return indexes[0], nil
}

func normalizedCommands(commands []Command) []Command {
	for i := range commands {
		commands[i] = commands[i].normalizedScaleMetadata()
	}
	return commands
}

func appendCommandBatch(
	ctx context.Context,
	journal *Journal,
	commands []Command,
	options BatchOptions,
) ([]uint64, error) {
	future, err := journal.AppendBatch(ctx, commands, options)
	if err != nil {
		return nil, err
	}
	return future.Wait(ctx)
}

func applyCommand(t *testing.T, book *engine.Orderbook, command Command) {
	t.Helper()
	var err error
	switch command.Kind {
	case KindPlaceLimit:
		_, err = book.PlaceLimitOrder(command.Price, command.Order())
	case KindPlaceMarket:
		_, err = book.PlaceMarketOrder(command.Order())
	case KindCancel:
		err = book.CancelOrderByIDAt(command.OrderID, command.Timestamp)
	case KindMove:
		_, err = book.MoveOrderByIDAt(
			command.OrderID,
			command.Price,
			command.Size,
			command.Timestamp,
		)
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

func assertCommandTerms(t *testing.T, command Command) {
	t.Helper()
	if command.QuantityUnit != engine.QuantityUnitBase {
		t.Fatalf("quantity unit = %s", command.QuantityUnit)
	}
	if command.TimeInForce != engine.TimeInForceIOC {
		t.Fatalf("time in force = %s", command.TimeInForce)
	}
}

func drainEngineEvents(queue *engine.EventQueue) []engine.Event {
	events := make([]engine.Event, 0)
	for {
		event, ok := queue.TryNext()
		if !ok {
			return events
		}
		events = append(events, event)
	}
}
