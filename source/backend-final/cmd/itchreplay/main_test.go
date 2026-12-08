package main

import (
	"context"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/command"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/ingest"
)

type testAppender func(context.Context, []byte) (uint64, error)

func (a testAppender) Append(ctx context.Context, payload []byte) (uint64, error) {
	return a(ctx, payload)
}

func TestParseUserIDsSupportsRanges(t *testing.T) {
	users, err := parseUserIDs("7,8,2000-2002")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(users, []int64{7, 8, 2000, 2001, 2002}) {
		t.Fatalf("users=%v", users)
	}
}

func TestParseMarketsDeduplicates(t *testing.T) {
	markets, err := parseMarkets("ETH, BTC,ETH")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(markets, []string{"ETH", "BTC"}) {
		t.Fatalf("markets=%v", markets)
	}
}

func TestWorkerMapsStockToItsOwnMarket(t *testing.T) {
	worker := &replayWorker{cfg: config{
		markets: []string{"AAPL-USDT", "MSFT-USDT"},
		marketByStock: map[string]string{
			"AAPL": "AAPL-USDT",
			"MSFT": "MSFT-USDT",
		},
	}}
	if got := worker.marketFor("AAPL", 1); got != "AAPL-USDT" {
		t.Fatalf("AAPL mapped to %s", got)
	}
	if got := worker.marketFor("MSFT", 0); got != "MSFT-USDT" {
		t.Fatalf("MSFT mapped to %s", got)
	}
}

func TestWorkerMapsSpecialNasdaqSymbolToCanonicalMarket(t *testing.T) {
	worker := &replayWorker{cfg: config{
		quote:        "USDT",
		markets:      []string{"AAM__14-USDT"},
		marketByName: map[string]struct{}{"AAM__14-USDT": {}},
	}}
	if got := worker.marketFor("AAM+", 14); got != "AAM__14-USDT" {
		t.Fatalf("AAM+ mapped to %s", got)
	}
}

func TestReadMarketFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "markets.list")
	if err := os.WriteFile(path, []byte("# markets\nAAPL-USDT\nMSFT-USDT\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	markets, err := readMarketFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(markets, []string{"AAPL-USDT", "MSFT-USDT"}) {
		t.Fatalf("markets=%v", markets)
	}
}

func TestPaceDoesNotBlockWhenReplayIsBehind(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	started := time.Now()
	pace(ctx, started, 1, 1_000_000_000, 100_000)
	if time.Since(started) > 5*time.Millisecond {
		t.Fatal("pace blocked despite being behind the requested replay clock")
	}
}

func TestOrderNotFoundIsAnExpectedLifecycleDrift(t *testing.T) {
	if !isOrderNotFound(errors.New("ingest: remote append failed: gateway: order not found")) {
		t.Fatal("expected order-not-found classification")
	}
	if isOrderNotFound(errors.New("ingest: connection refused")) {
		t.Fatal("unexpected classification for transport error")
	}
}

func TestReplaySourceSendsAddAndDeleteCommands(t *testing.T) {
	frameData := append(
		append(itchFrame('R', 19, func(msg []byte) {
			binary.BigEndian.PutUint16(msg[1:3], 1)
			copy(msg[11:19], []byte("AAPL    "))
		}), itchFrame('A', 36, func(msg []byte) {
			binary.BigEndian.PutUint16(msg[1:3], 1)
			putFrameTimestamp(msg, 1)
			binary.BigEndian.PutUint64(msg[11:19], 42)
			msg[19] = 'B'
			binary.BigEndian.PutUint32(msg[20:24], 10)
			copy(msg[24:32], []byte("AAPL    "))
			binary.BigEndian.PutUint32(msg[32:36], 1000000)
		})...),
		itchFrame('D', 19, func(msg []byte) {
			binary.BigEndian.PutUint16(msg[1:3], 1)
			putFrameTimestamp(msg, 2)
			binary.BigEndian.PutUint64(msg[11:19], 42)
		})...,
	)
	source := filepath.Join(t.TempDir(), "sample.itch")
	if err := os.WriteFile(source, frameData, 0o600); err != nil {
		t.Fatal(err)
	}
	socket := filepath.Join(t.TempDir(), "ingest.sock")
	var (
		mu       sync.Mutex
		payloads [][]byte
	)
	server, err := ingest.NewServer(socket, testAppender(func(_ context.Context, payload []byte) (uint64, error) {
		if _, err := command.Decode(payload); err != nil {
			return 0, err
		}
		mu.Lock()
		payloads = append(payloads, append([]byte(nil), payload...))
		mu.Unlock()
		return uint64(len(payloads)), nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = server.Serve() }()
	defer server.Close()

	cfg := config{
		socket:                  socket,
		markets:                 []string{"AAPL-USDT"},
		marketByStock:           map[string]string{"AAPL": "AAPL-USDT"},
		userIDs:                 []int64{7},
		source:                  source,
		workers:                 1,
		queueDepth:              16,
		maxOutstandingPerWorker: 8,
		maxSharesPerOrder:       1_000,
		sizeMultiplier:          1,
		statusEvery:             time.Second,
		requestTimeout:          time.Second,
	}
	cfg.maxOutstanding = 8
	state := newRunState()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	workers, workerWG, err := runWorkers(ctx, cfg, state, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := replaySource(ctx, cfg, state, nil, workers); err != nil && !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	cancel()
	workerWG.Wait()

	mu.Lock()
	defer mu.Unlock()
	if len(payloads) != 2 {
		t.Fatalf("payloads=%d want=2 state=%+v", len(payloads), state.snapshot())
	}
	first, err := command.Decode(payloads[0])
	if err != nil {
		t.Fatal(err)
	}
	second, err := command.Decode(payloads[1])
	if err != nil {
		t.Fatal(err)
	}
	if first.Kind != command.KindPlaceLimit ||
		first.Market != "AAPL-USDT" ||
		first.UserID != 7 ||
		first.Price != engine.PriceTicks(10_000_000_000) {
		t.Fatalf("unexpected place command: %+v", first)
	}
	if second.Kind != command.KindCancel || second.OrderID != first.OrderID {
		t.Fatalf("unexpected cancel command: %+v", second)
	}
}

func itchFrame(messageType byte, length int, fill func([]byte)) []byte {
	message := make([]byte, length)
	message[0] = messageType
	fill(message)
	result := make([]byte, 2+length)
	binary.BigEndian.PutUint16(result[:2], uint16(length))
	copy(result[2:], message)
	return result
}

func putFrameTimestamp(message []byte, value uint64) {
	for index := 0; index < 6; index++ {
		message[5+index] = byte(value >> uint(40-8*index))
	}
}
