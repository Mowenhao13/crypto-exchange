package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/command"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/ingest"
	itchreplay "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/replay/itch"
	itchpartition "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/replay/partition"
)

type batchRecordingAppender struct {
	mu         sync.Mutex
	payloads   [][]byte
	batches    int
	batchSizes []int
}

type overloadOnceAppender struct {
	mu    sync.Mutex
	calls int
}

type alwaysFailBatchAppender struct {
	mu    sync.Mutex
	calls int
}

type partitionRecordingAppender struct {
	mu sync.Mutex

	commands map[string][]command.Command
	total    int

	aaplStarted chan struct{}
	releaseAAPL chan struct{}
	msftDone    chan struct{}
	aaplOnce    sync.Once
	msftOnce    sync.Once
}

func newPartitionRecordingAppender() *partitionRecordingAppender {
	return &partitionRecordingAppender{
		commands:    make(map[string][]command.Command),
		aaplStarted: make(chan struct{}),
		releaseAAPL: make(chan struct{}),
		msftDone:    make(chan struct{}),
	}
}

func (a *partitionRecordingAppender) Append(ctx context.Context, payload []byte) (uint64, error) {
	results, err := a.AppendBatch(ctx, [][]byte{payload})
	if err != nil {
		return 0, err
	}
	return results[0].Index, results[0].Err
}

func (a *partitionRecordingAppender) AppendBatch(
	ctx context.Context,
	payloads [][]byte,
) ([]ingest.AppendResult, error) {
	commands := make([]command.Command, len(payloads))
	hasAAPL := false
	hasMSFT := false
	for i := range payloads {
		cmd, err := command.Decode(payloads[i])
		if err != nil {
			return nil, err
		}
		commands[i] = cmd
		hasAAPL = hasAAPL || cmd.Market == "AAPL-USDT"
		hasMSFT = hasMSFT || cmd.Market == "MSFT-USDT"
	}
	if hasAAPL {
		a.aaplOnce.Do(func() {
			close(a.aaplStarted)
			select {
			case <-a.releaseAAPL:
			case <-ctx.Done():
			}
		})
	}
	if hasMSFT {
		a.msftOnce.Do(func() {
			close(a.msftDone)
		})
	}

	a.mu.Lock()
	defer a.mu.Unlock()
	results := make([]ingest.AppendResult, len(commands))
	for i := range commands {
		a.total++
		a.commands[commands[i].Market] = append(a.commands[commands[i].Market], commands[i])
		results[i] = ingest.AppendResult{Index: uint64(a.total)}
	}
	return results, nil
}

func (a *batchRecordingAppender) Append(ctx context.Context, payload []byte) (uint64, error) {
	results, err := a.AppendBatch(ctx, [][]byte{payload})
	if err != nil {
		return 0, err
	}
	return results[0].Index, results[0].Err
}

func (a *batchRecordingAppender) AppendBatch(
	_ context.Context,
	payloads [][]byte,
) ([]ingest.AppendResult, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.batches++
	a.batchSizes = append(a.batchSizes, len(payloads))
	results := make([]ingest.AppendResult, len(payloads))
	for i := range payloads {
		if _, err := command.Decode(payloads[i]); err != nil {
			return nil, err
		}
		a.payloads = append(a.payloads, append([]byte(nil), payloads[i]...))
		results[i] = ingest.AppendResult{Index: uint64(len(a.payloads))}
	}
	return results, nil
}

func (a *overloadOnceAppender) Append(ctx context.Context, payload []byte) (uint64, error) {
	results, err := a.AppendBatch(ctx, [][]byte{payload})
	if err != nil {
		return 0, err
	}
	return results[0].Index, results[0].Err
}

func (a *overloadOnceAppender) AppendBatch(
	_ context.Context,
	payloads [][]byte,
) ([]ingest.AppendResult, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.calls++
	results := make([]ingest.AppendResult, len(payloads))
	if a.calls == 1 {
		for i := range results {
			results[i].Err = errors.New("account durable: projection overloaded")
		}
		return results, nil
	}
	for i := range results {
		results[i].Index = uint64(i + 1)
	}
	return results, nil
}

func (a *alwaysFailBatchAppender) Append(ctx context.Context, payload []byte) (uint64, error) {
	_, err := a.AppendBatch(ctx, [][]byte{payload})
	return 0, err
}

func (a *alwaysFailBatchAppender) AppendBatch(
	_ context.Context,
	_ [][]byte,
) ([]ingest.AppendResult, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.calls++
	return nil, errors.New("permission denied")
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

func TestMarketOutstandingLimitsUseWeightTiers(t *testing.T) {
	cfg := config{
		marketPeakByLocate: map[uint16]int64{
			1: 100_000,
			2: 10_000,
			3: 1_000,
			4: 999,
		},
		ultraHotPeakMessages:    100_000,
		activeMarketPeak:        10_000,
		normalMarketPeak:        1_000,
		maxOutstandingUltraHot:  32_768,
		maxOutstandingActive:    4_096,
		maxOutstandingNormal:    256,
		maxOutstandingCold:      64,
		maxOutstandingPerMarket: 128,
	}
	cases := map[uint16]int{
		1:  32_768,
		2:  4_096,
		3:  256,
		4:  64,
		99: 128,
	}
	for locate, want := range cases {
		if got := cfg.maxOutstandingForMarket(locate); got != want {
			t.Fatalf("locate %d limit=%d want=%d", locate, got, want)
		}
	}
}

func TestPartitionForUsesStaticPlan(t *testing.T) {
	cfg := config{
		workers: 2,
		partitionByLocate: map[uint16]int{
			1: 0,
			2: 1,
		},
		partitionPlan: &itchpartition.Plan{},
	}
	for _, message := range []itchreplay.Message{
		{StockLocate: 1},
		{StockLocate: 1},
		{StockLocate: 2},
	} {
		if got, ok := cfg.partitionFor(message); !ok || got != cfg.partitionByLocate[message.StockLocate] {
			t.Fatalf("locate %d routed to (%d, %v)", message.StockLocate, got, ok)
		}
	}
	if _, ok := cfg.partitionFor(itchreplay.Message{StockLocate: 99}); ok {
		t.Fatal("unknown stock locate was routed")
	}
}

func TestRunWorkersDoesNotStartGoroutinePerColdLane(t *testing.T) {
	before := runtime.NumGoroutine()
	cfg := config{
		workers:                 1_023,
		workerPoolCapacity:      4_096,
		workerPoolBurst:         2_048,
		queueDepth:              65_536,
		batchSize:               2_048,
		maxBatchCommands:        128,
		batchDelay:              time.Millisecond,
		maxInflightCommands:     4_096,
		maxOutstandingPerWorker: 512,
		maxOutstandingPerMarket: 64,
		markets:                 []string{"AAPL-USDT"},
	}
	_, scheduler, err := runWorkers(context.Background(), cfg, newRunState(), nil)
	if err != nil {
		t.Fatal(err)
	}
	after := runtime.NumGoroutine()
	scheduler.close()
	if delta := after - before; delta > 64 {
		t.Fatalf("cold lanes started %d goroutines, want bounded pool overhead", delta)
	}
}

func TestOrderNotFoundIsAnExpectedLifecycleDrift(t *testing.T) {
	if !isOrderNotFound(errors.New("ingest: remote append failed: gateway: order not found")) {
		t.Fatal("expected order-not-found classification")
	}
	if !isOrderNotFound(errors.New("ingest: remote append failed: order 389267199740710939 not found")) {
		t.Fatal("expected numeric order-not-found classification")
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
	appender := &batchRecordingAppender{}
	server, err := ingest.NewServer(socket, appender)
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
		workerPoolCapacity:      4,
		workerPoolBurst:         4,
		queueDepth:              16,
		batchSize:               16,
		maxBatchCommands:        128,
		batchDelay:              25 * time.Millisecond,
		maxInflightCommands:     4_096,
		maxOutstandingPerWorker: 8,
		maxOutstandingPerMarket: 8,
		maxSharesPerOrder:       1_000,
		sizeMultiplier:          1,
		statusEvery:             time.Second,
		requestTimeout:          time.Second,
	}
	cfg.maxOutstanding = 8
	state := newRunState()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	workers, scheduler, err := runWorkers(ctx, cfg, state, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := replaySource(ctx, cfg, state, nil, workers, scheduler); err != nil && !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	cancel()
	scheduler.close()

	appender.mu.Lock()
	defer appender.mu.Unlock()
	if appender.batches != 1 {
		t.Fatalf("batches=%d want=1", appender.batches)
	}
	if len(appender.payloads) != 2 {
		t.Fatalf("payloads=%d want=2 state=%+v", len(appender.payloads), state.snapshot())
	}
	first, err := command.Decode(appender.payloads[0])
	if err != nil {
		t.Fatal(err)
	}
	second, err := command.Decode(appender.payloads[1])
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

func TestPartitionReplayKeepsStockOrderAndAllowsParallelPartitions(t *testing.T) {
	frameData := make([]byte, 0)
	frameData = append(frameData, itchFrame('R', 19, func(msg []byte) {
		binary.BigEndian.PutUint16(msg[1:3], 1)
		copy(msg[11:19], []byte("AAPL    "))
	})...)
	frameData = append(frameData, itchFrame('R', 19, func(msg []byte) {
		binary.BigEndian.PutUint16(msg[1:3], 2)
		copy(msg[11:19], []byte("MSFT    "))
	})...)
	add := func(locate uint16, stock string, timestamp uint64, ref uint64) []byte {
		return itchFrame('A', 36, func(msg []byte) {
			binary.BigEndian.PutUint16(msg[1:3], locate)
			putFrameTimestamp(msg, timestamp)
			binary.BigEndian.PutUint64(msg[11:19], ref)
			msg[19] = 'B'
			binary.BigEndian.PutUint32(msg[20:24], 10)
			copy(msg[24:32], []byte(stock))
			binary.BigEndian.PutUint32(msg[32:36], 1_000_000)
		})
	}
	deleteMessage := func(locate uint16, timestamp uint64, ref uint64) []byte {
		return itchFrame('D', 19, func(msg []byte) {
			binary.BigEndian.PutUint16(msg[1:3], locate)
			putFrameTimestamp(msg, timestamp)
			binary.BigEndian.PutUint64(msg[11:19], ref)
		})
	}
	frameData = append(frameData, add(1, "AAPL    ", 1, 1)...)
	frameData = append(frameData, add(1, "AAPL    ", 2, 2)...)
	frameData = append(frameData, add(2, "MSFT    ", 3, 3)...)
	frameData = append(frameData, deleteMessage(1, 4, 1)...)

	source := filepath.Join(t.TempDir(), "partitioned.itch")
	if err := os.WriteFile(source, frameData, 0o600); err != nil {
		t.Fatal(err)
	}
	socket := filepath.Join(t.TempDir(), "ingest.sock")
	appender := newPartitionRecordingAppender()
	server, err := ingest.NewServer(socket, appender)
	if err != nil {
		t.Fatal(err)
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve() }()
	defer func() {
		_ = server.Close()
		<-serveDone
	}()
	releaseOnce := sync.Once{}
	release := func() {
		releaseOnce.Do(func() {
			close(appender.releaseAAPL)
		})
	}
	defer release()

	plan := &itchpartition.Plan{
		Version:        itchpartition.PlanVersion,
		Source:         source,
		Strategy:       itchpartition.Strategy,
		PartitionCount: 2,
		CPUs:           []int{0, 1},
		Partitions: []itchpartition.Spec{
			{ID: 0, CPU: 0, Stocks: []itchpartition.StockSpec{{StockLocate: 1, Stock: "AAPL", Market: "AAPL-USDT"}}},
			{ID: 1, CPU: 1, Stocks: []itchpartition.StockSpec{{StockLocate: 2, Stock: "MSFT", Market: "MSFT-USDT"}}},
		},
	}
	cfg := config{
		socket:                  socket,
		source:                  source,
		speed:                   1,
		markets:                 []string{"AAPL-USDT", "MSFT-USDT"},
		marketByStock:           map[string]string{"AAPL": "AAPL-USDT", "MSFT": "MSFT-USDT"},
		userIDs:                 []int64{7},
		workers:                 plan.PartitionCount,
		queueDepth:              64,
		batchSize:               16,
		maxBatchCommands:        128,
		batchDelay:              5 * time.Millisecond,
		maxInflightCommands:     4_096,
		maxOutstanding:          8,
		maxOutstandingPerWorker: 4,
		maxOutstandingPerMarket: 8,
		maxSharesPerOrder:       1_000,
		sizeMultiplier:          1,
		requestTimeout:          time.Second,
		partitionPlan:           plan,
		partitionByLocate:       plan.PartitionByStock(),
	}
	state := newRunState()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	workers, scheduler, err := runWorkers(ctx, cfg, state, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer scheduler.close()

	replayDone := make(chan error, 1)
	go func() {
		replayDone <- replaySource(ctx, cfg, state, nil, workers, scheduler)
	}()
	select {
	case <-appender.aaplStarted:
	case <-time.After(time.Second):
		t.Fatal("AAPL partition did not submit")
	}
	select {
	case <-appender.msftDone:
	case <-time.After(time.Second):
		t.Fatal("MSFT partition was blocked by AAPL")
	}
	release()
	select {
	case err := <-replayDone:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("partition replay did not finish")
	}
	cancel()
	scheduler.close()

	appender.mu.Lock()
	aapl := append([]command.Command(nil), appender.commands["AAPL-USDT"]...)
	msft := append([]command.Command(nil), appender.commands["MSFT-USDT"]...)
	appender.mu.Unlock()
	if len(aapl) < 3 {
		t.Fatalf("AAPL commands=%d want at least 3", len(aapl))
	}
	if aapl[0].Kind != command.KindPlaceLimit ||
		aapl[1].Kind != command.KindPlaceLimit ||
		aapl[2].Kind != command.KindCancel {
		t.Fatalf("unexpected AAPL lifecycle order: %+v", aapl[:3])
	}
	if aapl[2].OrderID != aapl[0].OrderID {
		t.Fatalf(
			"AAPL cancel order=%d want first place order=%d",
			aapl[2].OrderID,
			aapl[0].OrderID,
		)
	}
	if len(msft) == 0 || msft[0].Kind != command.KindPlaceLimit {
		t.Fatalf("unexpected MSFT commands: %+v", msft)
	}
}

func TestPrepartitionedReplayReadsPartitionFilesInParallel(t *testing.T) {
	prepartitionDir := filepath.Join(t.TempDir(), "partitions")
	if err := os.MkdirAll(prepartitionDir, 0o750); err != nil {
		t.Fatal(err)
	}
	writePartition := func(id int, stock string, locate uint16, firstRef uint64) {
		t.Helper()
		data := addFrameForReplay(locate, stock, 1, firstRef)
		data = append(data, addFrameForReplay(locate, stock, 2, firstRef+1)...)
		data = append(data, deleteFrameForReplay(locate, 3, firstRef)...)
		if err := os.WriteFile(
			filepath.Join(prepartitionDir, itchpartition.ChunkFilename(id)),
			data,
			0o600,
		); err != nil {
			t.Fatal(err)
		}
	}
	writePartition(0, "AAPL", 1, 1)
	writePartition(1, "MSFT", 2, 3)
	manifestContents, err := json.Marshal(prepartitionManifest{
		Version:        1,
		PartitionCount: 2,
		Partitions:     []uint64{3, 3},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(prepartitionDir, "manifest.json"), manifestContents, 0o600); err != nil {
		t.Fatal(err)
	}

	socket := filepath.Join(t.TempDir(), "ingest.sock")
	appender := &batchRecordingAppender{}
	server, err := ingest.NewServer(socket, appender)
	if err != nil {
		t.Fatal(err)
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve() }()
	defer func() {
		_ = server.Close()
		<-serveDone
	}()

	plan := &itchpartition.Plan{
		Version:        itchpartition.PlanVersion,
		Source:         "prepartitioned",
		Strategy:       itchpartition.Strategy,
		PartitionCount: 2,
		CPUs:           []int{0, 1},
		Partitions: []itchpartition.Spec{
			{ID: 0, CPU: 0, Stocks: []itchpartition.StockSpec{{StockLocate: 1, Stock: "AAPL", Market: "AAPL-USDT"}}},
			{ID: 1, CPU: 1, Stocks: []itchpartition.StockSpec{{StockLocate: 2, Stock: "MSFT", Market: "MSFT-USDT"}}},
		},
	}
	cfg := config{
		socket:                  socket,
		speed:                   1,
		prepartitionDir:         prepartitionDir,
		partitionPlan:           plan,
		partitionByLocate:       plan.PartitionByStock(),
		markets:                 []string{"AAPL-USDT", "MSFT-USDT"},
		marketByStock:           map[string]string{"AAPL": "AAPL-USDT", "MSFT": "MSFT-USDT"},
		userIDs:                 []int64{7},
		workers:                 2,
		queueDepth:              64,
		batchSize:               16,
		maxBatchCommands:        128,
		batchDelay:              2 * time.Millisecond,
		maxInflightCommands:     4_096,
		maxOutstanding:          8,
		maxOutstandingPerWorker: 4,
		maxOutstandingPerMarket: 8,
		maxSharesPerOrder:       1_000,
		sizeMultiplier:          1,
		requestTimeout:          time.Second,
	}
	state := newRunState()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	workers, scheduler, err := runWorkers(ctx, cfg, state, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer scheduler.close()
	if err := replayPrepartitionedSource(ctx, cfg, state, nil, workers, scheduler); err != nil {
		t.Fatal(err)
	}

	appender.mu.Lock()
	defer appender.mu.Unlock()
	if len(appender.payloads) != 8 {
		t.Fatalf("payloads=%d want=8", len(appender.payloads))
	}
	counts := map[string]int{}
	for _, payload := range appender.payloads {
		cmd, err := command.Decode(payload)
		if err != nil {
			t.Fatal(err)
		}
		counts[cmd.Market]++
	}
	if counts["AAPL-USDT"] != 4 || counts["MSFT-USDT"] != 4 {
		t.Fatalf("market command counts=%v", counts)
	}
	if state.sourceLoops.Load() != 1 {
		t.Fatalf("source loops=%d", state.sourceLoops.Load())
	}
}

func TestHandleBatchCapsExpandedCommandsPerUDSTransaction(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "ingest.sock")
	appender := &batchRecordingAppender{}
	server, err := ingest.NewServer(socket, appender)
	if err != nil {
		t.Fatal(err)
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve() }()
	defer func() {
		_ = server.Close()
		<-serveDone
	}()

	cfg := config{
		socket:                  socket,
		markets:                 []string{"AAPL-USDT"},
		marketByStock:           map[string]string{"AAPL": "AAPL-USDT"},
		userIDs:                 []int64{7},
		workers:                 1,
		queueDepth:              16,
		batchSize:               128,
		maxBatchCommands:        64,
		maxInflightCommands:     4_096,
		maxOutstanding:          128,
		maxOutstandingPerWorker: 128,
		maxOutstandingPerMarket: 128,
		maxSharesPerOrder:       1_000,
		sizeMultiplier:          1,
		requestTimeout:          time.Second,
	}
	worker, err := newReplayWorker(0, cfg, newRunState(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer worker.client.Close()

	messages := make([]itchreplay.Message, 100)
	for i := range messages {
		messages[i] = itchreplay.Message{
			Type:        itchreplay.MessageAddNoMPID,
			StockLocate: 1,
			Stock:       "AAPL",
			OrderRef:    uint64(i + 1),
			Side:        'B',
			Shares:      10,
			Price:       1_000_000,
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := worker.handleBatch(ctx, messages); err != nil {
		t.Fatal(err)
	}
	appender.mu.Lock()
	defer appender.mu.Unlock()
	if len(appender.payloads) != len(messages) {
		t.Fatalf("commands=%d want=%d", len(appender.payloads), len(messages))
	}
	if len(appender.batchSizes) < 2 {
		t.Fatalf("batch sizes=%v want multiple transactions", appender.batchSizes)
	}
	for _, size := range appender.batchSizes {
		if size > cfg.maxBatchCommands {
			t.Fatalf("batch size=%d exceeds limit=%d", size, cfg.maxBatchCommands)
		}
	}
}

func TestHandleBatchSeparatesAttemptsFromOverloadRetries(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "ingest.sock")
	appender := &overloadOnceAppender{}
	server, err := ingest.NewServer(socket, appender)
	if err != nil {
		t.Fatal(err)
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve() }()
	defer func() {
		_ = server.Close()
		<-serveDone
	}()

	cfg := config{
		socket:                  socket,
		markets:                 []string{"AAPL-USDT"},
		marketByStock:           map[string]string{"AAPL": "AAPL-USDT"},
		userIDs:                 []int64{7},
		workers:                 1,
		queueDepth:              16,
		batchSize:               16,
		maxBatchCommands:        128,
		maxInflightCommands:     4_096,
		maxOutstanding:          8,
		maxOutstandingPerWorker: 8,
		maxOutstandingPerMarket: 8,
		maxSharesPerOrder:       1_000,
		sizeMultiplier:          1,
		requestTimeout:          time.Second,
	}
	state := newRunState()
	worker, err := newReplayWorker(0, cfg, state, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer worker.client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := worker.handleBatch(ctx, []itchreplay.Message{{
		Type:        itchreplay.MessageAddNoMPID,
		StockLocate: 1,
		Stock:       "AAPL",
		OrderRef:    1,
		Side:        'B',
		Shares:      10,
		Price:       1_000_000,
	}}); err != nil {
		t.Fatal(err)
	}
	snapshot := state.snapshot()
	if snapshot.Commands != 1 || snapshot.Attempts != 2 || snapshot.Overloads != 1 {
		t.Fatalf("commands=%d attempts=%d overloads=%d",
			snapshot.Commands,
			snapshot.Attempts,
			snapshot.Overloads,
		)
	}
	appender.mu.Lock()
	defer appender.mu.Unlock()
	if appender.calls != 2 {
		t.Fatalf("appender calls=%d want=2", appender.calls)
	}
}

func TestResetWorkersCleansOrdersAfterReplayContextEnds(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "ingest.sock")
	appender := &batchRecordingAppender{}
	server, err := ingest.NewServer(socket, appender)
	if err != nil {
		t.Fatal(err)
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve() }()
	defer func() {
		_ = server.Close()
		<-serveDone
	}()

	cfg := config{
		socket:                  socket,
		markets:                 []string{"AAPL-USDT"},
		marketByStock:           map[string]string{"AAPL": "AAPL-USDT"},
		userIDs:                 []int64{7},
		workers:                 1,
		queueDepth:              16,
		batchSize:               16,
		maxBatchCommands:        128,
		maxInflightCommands:     4_096,
		maxOutstanding:          8,
		maxOutstandingPerWorker: 8,
		maxOutstandingPerMarket: 8,
		maxSharesPerOrder:       1_000,
		sizeMultiplier:          1,
		requestTimeout:          time.Second,
	}
	state := newRunState()
	workerCtx, workerCancel := context.WithCancel(context.Background())
	defer workerCancel()
	workers, scheduler, err := runWorkers(workerCtx, cfg, state, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer scheduler.close()

	orderID, err := workers[0].orderIDs.NextOrderID()
	if err != nil {
		t.Fatal(err)
	}
	workers[0].addOrder(1, liveOrder{
		exchangeID: orderID,
		userID:     7,
		market:     "AAPL-USDT",
		price:      1_000_000,
		remaining:  10,
		bid:        true,
		stock:      "AAPL",
	})

	replayCtx, replayCancel := context.WithCancel(context.Background())
	replayCancel()
	if !errors.Is(replayCtx.Err(), context.Canceled) {
		t.Fatal("replay context did not end")
	}
	cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cleanupCancel()
	if err := resetWorkers(cleanupCtx, workers, scheduler, state, true); err != nil {
		t.Fatal(err)
	}
	if len(workers[0].orders) != 0 || state.liveOrders.Load() != 0 {
		t.Fatalf(
			"cleanup left orders=%d live_orders=%d",
			len(workers[0].orders),
			state.liveOrders.Load(),
		)
	}
	appender.mu.Lock()
	defer appender.mu.Unlock()
	if len(appender.payloads) != 1 {
		t.Fatalf("cleanup payloads=%d want=1", len(appender.payloads))
	}
	cancelCommand, err := command.Decode(appender.payloads[0])
	if err != nil {
		t.Fatal(err)
	}
	if cancelCommand.Kind != command.KindCancel || cancelCommand.OrderID != orderID {
		t.Fatalf("unexpected cleanup command: %+v", cancelCommand)
	}
}

func TestResetWorkersRetainsOrdersWhenCancelFails(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "ingest.sock")
	appender := &alwaysFailBatchAppender{}
	server, err := ingest.NewServer(socket, appender)
	if err != nil {
		t.Fatal(err)
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve() }()
	defer func() {
		_ = server.Close()
		<-serveDone
	}()

	cfg := config{
		socket:                  socket,
		markets:                 []string{"AAPL-USDT"},
		marketByStock:           map[string]string{"AAPL": "AAPL-USDT"},
		userIDs:                 []int64{7},
		workers:                 1,
		queueDepth:              16,
		batchSize:               16,
		maxBatchCommands:        128,
		maxInflightCommands:     4_096,
		maxOutstanding:          8,
		maxOutstandingPerWorker: 8,
		maxOutstandingPerMarket: 8,
		maxSharesPerOrder:       1_000,
		sizeMultiplier:          1,
		requestTimeout:          time.Second,
	}
	state := newRunState()
	workerCtx, workerCancel := context.WithCancel(context.Background())
	defer workerCancel()
	workers, scheduler, err := runWorkers(workerCtx, cfg, state, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer scheduler.close()

	orderID, err := workers[0].orderIDs.NextOrderID()
	if err != nil {
		t.Fatal(err)
	}
	workers[0].addOrder(1, liveOrder{
		exchangeID: orderID,
		userID:     7,
		market:     "AAPL-USDT",
		price:      1_000_000,
		remaining:  10,
		bid:        true,
		stock:      "AAPL",
	})

	cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), time.Second)
	defer cleanupCancel()
	err = resetWorkers(cleanupCtx, workers, scheduler, state, true)
	if err == nil {
		t.Fatal("cleanup unexpectedly succeeded")
	}
	if len(workers[0].orders) != 1 || state.liveOrders.Load() != 1 {
		t.Fatalf("failed cleanup orders=%d live_orders=%d",
			len(workers[0].orders),
			state.liveOrders.Load(),
		)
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

func addFrameForReplay(locate uint16, stock string, timestamp uint64, reference uint64) []byte {
	return itchFrame('A', 36, func(message []byte) {
		binary.BigEndian.PutUint16(message[1:3], locate)
		putFrameTimestamp(message, timestamp)
		binary.BigEndian.PutUint64(message[11:19], reference)
		message[19] = 'B'
		binary.BigEndian.PutUint32(message[20:24], 10)
		copy(message[24:32], []byte(stock+"    "))
		binary.BigEndian.PutUint32(message[32:36], 1_000_000)
	})
}

func deleteFrameForReplay(locate uint16, timestamp uint64, reference uint64) []byte {
	return itchFrame('D', 19, func(message []byte) {
		binary.BigEndian.PutUint16(message[1:3], locate)
		putFrameTimestamp(message, timestamp)
		binary.BigEndian.PutUint64(message[11:19], reference)
	})
}

func putFrameTimestamp(message []byte, value uint64) {
	for index := 0; index < 6; index++ {
		message[5+index] = byte(value >> uint(40-8*index))
	}
}
