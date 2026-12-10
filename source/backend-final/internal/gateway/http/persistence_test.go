package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/auth"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/command"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/ingest"
	snapshotstore "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/snapshot"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/wal"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/sequencer"
	userservice "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/user"
	"github.com/labstack/echo/v4"
)

func TestSequencerHTTPStatusMapsAdmissionErrors(t *testing.T) {
	cases := []struct {
		err  error
		code int
	}{
		{sequencer.ErrOverloaded, http.StatusTooManyRequests},
		{engine.ErrOrderPoolExhausted, http.StatusTooManyRequests},
		{sequencer.ErrUnavailable, http.StatusServiceUnavailable},
		{sequencer.ErrClosed, http.StatusServiceUnavailable},
		{context.DeadlineExceeded, http.StatusGatewayTimeout},
		{errors.New("invalid command"), http.StatusBadRequest},
	}
	for _, test := range cases {
		if got := sequencerHTTPStatus(test.err); got != test.code {
			t.Fatalf("sequencerHTTPStatus(%v) = %d, want %d", test.err, got, test.code)
		}
	}
}

func TestExchangePlaceOrderWritesWALAndRecovers(t *testing.T) {
	ex := newPersistedTestExchangeWithInterval(t, "off", "10ms")
	e := echo.New()
	e.POST("/order", ex.authorized(auth.PermissionOrderWrite, ex.handlePlaceOrder))

	response := performAuthenticatedRequest(t, e, ex, 1, http.MethodPost, "/order", `{
		"UserID": 1,
		"Type": "LIMIT",
		"Bid": true,
		"Size": 2,
		"Price": 9000,
		"Market": "ETH"
	}`)
	if response.Code != http.StatusOK {
		t.Fatalf("place order status %d body %s", response.Code, response.Body.String())
	}
	var placed PlaceOrderResponse
	if err := json.NewDecoder(response.Body).Decode(&placed); err != nil {
		t.Fatal(err)
	}
	if placed.OrderID == 0 {
		t.Fatal("expected order ID")
	}
	book := ex.orderbooks[MarketETH]
	if book.ActiveOrderCount() != 1 {
		t.Fatalf("active orders = %d", book.ActiveOrderCount())
	}
	waitFor(t, func() bool {
		base, err := ex.runtime.journal.BaseIndex()
		return err == nil && base >= 2
	})
	dataDir := exchangeDataDir()
	if err := ex.Close(); err != nil {
		t.Fatal(err)
	}

	journal, err := command.Open(filepath.Join(dataDir, "wal", "commands"), wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	base, err := journal.BaseIndex()
	if err != nil {
		t.Fatal(err)
	}
	if base != 2 {
		t.Fatalf("WAL base index = %d, want 2", base)
	}
	count := 0
	if err := journal.ReplayFrom(base, func(_ uint64, cmd command.Command) error {
		count++
		if cmd.Kind != command.KindPlaceLimit || cmd.OrderID != placed.OrderID {
			t.Fatalf("unexpected command: %+v", cmd)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("records beyond WAL base = %d, want 0", count)
	}
	if err := journal.Close(); err != nil {
		t.Fatal(err)
	}

	recovered := newPersistedTestExchangeAt(t, dataDir, "off")
	defer recovered.Close()
	recoveredBook := recovered.orderbooks[MarketETH]
	if recoveredBook.ActiveOrderCount() != 1 {
		t.Fatalf("recovered active orders = %d", recoveredBook.ActiveOrderCount())
	}
	snapshot, ok := recoveredBook.OpenOrder(placed.OrderID)
	if !ok {
		t.Fatal("recovered order missing")
	}
	if snapshot.Price != 900_000_000_000 ||
		snapshot.Size != 200_000_000 ||
		!snapshot.Bid {
		t.Fatalf("unexpected recovered order: %+v", snapshot)
	}
	refs := recovered.orderIndex.UserOrders(1)
	market, ok := Market(""), false
	for _, ref := range refs {
		if ref.ID == placed.OrderID {
			market, ok = ref.Market, true
			break
		}
	}
	if len(refs) != 1 || !ok || market != MarketETH {
		t.Fatalf("recovered user order index: %+v", refs)
	}
}

func TestShadowSnapshotPublishesAndRecoversBundle(t *testing.T) {
	t.Setenv("EXCHANGE_SHADOW_SNAPSHOT", "true")
	dataDir := t.TempDir()
	ex := newPersistedTestExchangeAtWithInterval(t, dataDir, "off", "20ms")

	e := echo.New()
	e.POST("/order", ex.authorized(auth.PermissionOrderWrite, ex.handlePlaceOrder))
	response := performAuthenticatedRequest(t, e, ex, 1, http.MethodPost, "/order", `{
		"UserID": 1,
		"Type": "LIMIT",
		"Bid": true,
		"Size": 2,
		"Price": 9000,
		"Market": "ETH"
	}`)
	if response.Code != http.StatusOK {
		t.Fatalf("place order status %d body %s", response.Code, response.Body.String())
	}

	bundlePath := filepath.Join(dataDir, "snapshots", "exchange.bundle")
	manifestPath := snapshotstore.ManifestPath(bundlePath)
	waitFor(t, func() bool {
		manifest, err := snapshotstore.ReadManifest(manifestPath)
		return err == nil && manifest.WALIndex >= 1
	})
	if err := ex.Close(); err != nil {
		t.Fatal(err)
	}

	reopened := newPersistedTestExchangeAtWithInterval(t, dataDir, "off", "20ms")
	defer reopened.Close()
	if got := reopened.orderbooks[MarketETH].ActiveOrderCount(); got != 1 {
		t.Fatalf("recovered active orders=%d", got)
	}
}

func TestShardedSnapshotPublishesAndRecoversBundle(t *testing.T) {
	dataDir := t.TempDir()
	ex := newPersistedTestExchangeAtWithInterval(t, dataDir, "off", "20ms")

	e := echo.New()
	e.POST("/order", ex.authorized(auth.PermissionOrderWrite, ex.handlePlaceOrder))
	response := performAuthenticatedRequest(t, e, ex, 1, http.MethodPost, "/order", `{
		"UserID": 1,
		"Type": "LIMIT",
		"Bid": true,
		"Size": 2,
		"Price": 9000,
		"Market": "ETH"
	}`)
	if response.Code != http.StatusOK {
		t.Fatalf("place order status %d body %s", response.Code, response.Body.String())
	}

	waitFor(t, func() bool {
		matches, err := filepath.Glob(filepath.Join(
			dataDir,
			"snapshots",
			"shard-*",
			"exchange.bundle.meta",
		))
		if err != nil || len(matches) == 0 {
			return false
		}
		for _, path := range matches {
			if _, err := snapshotstore.ReadManifest(path); err != nil {
				return false
			}
		}
		return true
	})
	if err := ex.Close(); err != nil {
		t.Fatal(err)
	}

	reopened := newPersistedTestExchangeAtWithInterval(t, dataDir, "off", "20ms")
	defer reopened.Close()
	if got := reopened.orderbooks[MarketETH].ActiveOrderCount(); got != 1 {
		t.Fatalf("recovered active orders=%d", got)
	}
}

func TestLargeShardedRuntime(t *testing.T) {
	if os.Getenv("EXCHANGE_RUN_LARGE_MARKET_TEST") != "true" {
		t.Skip("set EXCHANGE_RUN_LARGE_MARKET_TEST=true to run")
	}
	dataDir := t.TempDir()
	marketsPath := filepath.Join(dataDir, "markets.list")
	var contents strings.Builder
	for i := 0; i < 12_056; i++ {
		fmt.Fprintf(&contents, "S%05d-USDT\n", i)
	}
	if err := os.WriteFile(marketsPath, []byte(contents.String()), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("EXCHANGE_DATA_DIR", dataDir)
	t.Setenv("EXCHANGE_INGEST_SOCKET", "off")
	t.Setenv("EXCHANGE_SNAPSHOT_INTERVAL", "1h")
	t.Setenv("EXCHANGE_WAL_SEGMENT_BYTES", "1048576")
	t.Setenv("EXCHANGE_ORDER_POOL_CAPACITY", "0")
	t.Setenv("EXCHANGE_MARKETS", "")
	t.Setenv("EXCHANGE_MARKETS_FILE", marketsPath)
	t.Setenv("EXCHANGE_PERSISTENCE_SHARDS", "32")
	t.Setenv("EXCHANGE_SEQUENCER_APPLY_QUEUE_DEPTH", "16")
	t.Setenv("SEQUENCER_NODE_ID", "3")

	users := userservice.NewService(userservice.NewMemoryStore())
	accounts := account.NewService()
	authService := newHTTPTestAuthService(t, users)
	before := runtime.NumGoroutine()
	ex, err := NewExchange(exchangePrivateKey, nil, users, accounts, authService)
	if err != nil {
		t.Fatal(err)
	}
	after := runtime.NumGoroutine()
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	t.Logf(
		"markets=%d shards=%d goroutines_before=%d goroutines_after=%d heap_alloc_mb=%.1f heap_sys_mb=%.1f",
		len(ex.orderbooks),
		len(ex.runtime.shards),
		before,
		after,
		float64(mem.HeapAlloc)/(1<<20),
		float64(mem.HeapSys)/(1<<20),
	)
	if len(ex.orderbooks) != 12_056 {
		t.Fatalf("markets=%d", len(ex.orderbooks))
	}
	if len(ex.runtime.shards) != 32 {
		t.Fatalf("shards=%d", len(ex.runtime.shards))
	}
	if err := ex.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestExternalShadowManifestTruncatesWAL(t *testing.T) {
	walDir := t.TempDir()
	journal, err := command.Open(walDir, wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()
	cmd := command.Command{
		Kind:         command.KindPlaceLimit,
		Market:       string(MarketETH),
		OrderID:      1,
		UserID:       1,
		Size:         1,
		Price:        100,
		Bid:          true,
		Timestamp:    1,
		QuantityUnit: engine.QuantityUnitBase,
		TimeInForce:  engine.TimeInForceGTC,
	}
	future, err := journal.Append(context.Background(), cmd)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := future.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}

	bundlePath := filepath.Join(t.TempDir(), "external.bundle")
	if err := snapshotstore.WriteManifest(
		snapshotstore.ManifestPath(bundlePath),
		snapshotstore.NewManifest(1, 1, 0, 1),
	); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go runShadowManifestTruncator(ctx, journal, bundlePath)
	deadline := time.Now().Add(3 * time.Second)
	for {
		base, err := journal.BaseIndex()
		if err == nil && base >= 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("external manifest did not advance WAL base")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestExchangeUsesSequencerAssignedTimestampInWAL(t *testing.T) {
	ex := newPersistedTestExchange(t, "off")
	e := echo.New()
	e.POST("/order", ex.authorized(auth.PermissionOrderWrite, ex.handlePlaceOrder))

	response := performAuthenticatedRequest(t, e, ex, 1, http.MethodPost, "/order", `{
		"UserID": 1,
		"Type": "LIMIT",
		"Bid": true,
		"Size": 2,
		"Price": 9000,
		"Market": "ETH"
	}`)
	if response.Code != http.StatusOK {
		t.Fatalf("place order status %d body %s", response.Code, response.Body.String())
	}
	var placed PlaceOrderResponse
	if err := json.NewDecoder(response.Body).Decode(&placed); err != nil {
		t.Fatal(err)
	}
	snapshot, ok := ex.orderbooks[MarketETH].OpenOrder(placed.OrderID)
	if !ok || snapshot.Timestamp <= 0 {
		t.Fatalf("sequencer timestamp missing from order: %+v", snapshot)
	}
	dataDir := exchangeDataDir()
	if err := ex.Close(); err != nil {
		t.Fatal(err)
	}

	journal, err := command.Open(filepath.Join(dataDir, "wal", "commands"), wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()
	found := false
	if err := journal.ReplayFrom(1, func(_ uint64, cmd command.Command) error {
		if cmd.OrderID != placed.OrderID {
			return nil
		}
		found = true
		if cmd.Timestamp != snapshot.Timestamp {
			t.Fatalf("WAL timestamp = %d, order timestamp = %d", cmd.Timestamp, snapshot.Timestamp)
		}
		if cmd.Timestamp <= 0 {
			t.Fatalf("WAL timestamp = %d", cmd.Timestamp)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !found {
		t.Fatal("placed command not found in WAL")
	}
}

func TestExchangeUDSIngressAppliesCommand(t *testing.T) {
	socketPath := filepath.Join(t.TempDir(), "ingest.sock")
	ex := newPersistedTestExchange(t, socketPath)
	defer ex.Close()

	payload, err := command.Encode(command.Command{
		Kind:      command.KindPlaceLimit,
		Market:    string(MarketETH),
		OrderID:   engine.OrderID(99),
		UserID:    7,
		Size:      3,
		Price:     9_500,
		Bid:       false,
		Timestamp: 100,
	})
	if err != nil {
		t.Fatal(err)
	}
	client := &ingest.Client{Path: socketPath}
	index, err := client.Append(context.Background(), payload)
	if err != nil {
		t.Fatal(err)
	}
	if index != 1 {
		t.Fatalf("WAL index = %d", index)
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	recovered, ok := ex.orderbooks[MarketETH].OpenOrder(99)
	if !ok {
		t.Fatal("UDS command was not applied")
	}
	if recovered.Size != 3 || recovered.Price != 9_500 || recovered.Bid {
		t.Fatalf("unexpected order: %+v", recovered)
	}
}

func TestExchangeCancelOrderUsesCommandWAL(t *testing.T) {
	ex := newPersistedTestExchange(t, "off")
	defer ex.Close()
	e := echo.New()
	e.POST("/order", ex.authorized(auth.PermissionOrderWrite, ex.handlePlaceOrder))
	e.DELETE("/order/:id", ex.authorized(auth.PermissionOrderWrite, ex.cancelOrder))

	response := performAuthenticatedRequest(t, e, ex, 1, http.MethodPost, "/order", `{
		"UserID": 1,
		"Type": "LIMIT",
		"Bid": true,
		"Size": 2,
		"Price": 9000,
		"Market": "ETH"
	}`)
	if response.Code != http.StatusOK {
		t.Fatalf("place order status %d body %s", response.Code, response.Body.String())
	}
	var placed PlaceOrderResponse
	if err := json.NewDecoder(response.Body).Decode(&placed); err != nil {
		t.Fatal(err)
	}
	response = performAuthenticatedRequest(
		t,
		e,
		ex,
		1,
		http.MethodDelete,
		"/order/"+placed.OrderID.String()+"?userID=1",
		"",
	)
	if response.Code != http.StatusOK {
		t.Fatalf("cancel status %d body %s", response.Code, response.Body.String())
	}
	if ex.orderbooks[MarketETH].ActiveOrderCount() != 0 {
		t.Fatal("expected order to be canceled")
	}
}

func TestExchangeOrderPoolExhaustionReturnsTooManyRequests(t *testing.T) {
	t.Setenv("EXCHANGE_ORDER_POOL_CAPACITY", "1")
	ex := newPersistedTestExchange(t, "off")
	defer ex.Close()
	e := echo.New()
	e.POST("/order", ex.authorized(auth.PermissionOrderWrite, ex.handlePlaceOrder))

	for i, wantStatus := range []int{http.StatusOK, http.StatusTooManyRequests} {
		response := performAuthenticatedRequest(t, e, ex, 1, http.MethodPost, "/order", `{
			"UserID": 1,
			"Type": "LIMIT",
			"Bid": true,
			"Size": 1,
			"Price": 9000,
			"Market": "ETH"
		}`)
		if response.Code != wantStatus {
			t.Fatalf("request %d status %d body %s", i+1, response.Code, response.Body.String())
		}
	}
	if got := ex.orderbooks[MarketETH].ActiveOrderCount(); got != 1 {
		t.Fatalf("active orders = %d, want 1", got)
	}
}

func TestExchangeSnapshotTruncatesOldSegments(t *testing.T) {
	ex := newPersistedTestExchangeWithInterval(t, "off", "10ms")
	defer ex.Close()
	for i := 1; i <= 5; i++ {
		if _, err := ex.runtime.sequencer.Submit(context.Background(), command.Command{
			Kind:      command.KindPlaceLimit,
			Market:    string(MarketETH),
			OrderID:   engine.OrderID(i),
			UserID:    1,
			Size:      1,
			Price:     engine.PriceTicks(9_000 + i),
			Bid:       true,
			Timestamp: int64(i),
		}); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, func() bool {
		base, err := ex.runtime.journal.BaseIndex()
		return err == nil && base >= 6
	})
	paths, err := filepath.Glob(filepath.Join(exchangeDataDir(), "wal", "commands", "*.wal"))
	if err != nil {
		t.Fatal(err)
	}
	if len(paths) >= 5 {
		t.Fatalf("old WAL segments were not deleted: %v", paths)
	}
}

func TestExchangeRoutesMarketsIndependently(t *testing.T) {
	ex := newPersistedTestExchange(t, "off")
	defer ex.Close()
	e := echo.New()
	e.POST("/order", ex.authorized(auth.PermissionOrderWrite, ex.handlePlaceOrder))
	token := issueTestBearerToken(t, ex, 1)

	type result struct {
		status int
		body   string
	}
	results := make(chan result, 2)
	for _, market := range []string{"ETH", "BTC"} {
		market := market
		go func() {
			response := performRequestWithHeaders(e, http.MethodPost, "/order", `{
				"UserID": 1,
				"Type": "LIMIT",
				"Bid": true,
				"Size": 1,
				"Price": 9000,
				"Market": "`+market+`"
			}`, map[string]string{
				echo.HeaderAuthorization: "Bearer " + token,
			})
			results <- result{status: response.Code, body: response.Body.String()}
		}()
	}
	for i := 0; i < 2; i++ {
		result := <-results
		if result.status != http.StatusOK {
			t.Fatalf("place order failed: %d %s", result.status, result.body)
		}
	}
	for _, market := range []Market{MarketETH, MarketBTC} {
		if ex.orderbooks[market].ActiveOrderCount() != 1 {
			t.Fatalf("%s active orders = %d", market, ex.orderbooks[market].ActiveOrderCount())
		}
	}
}

func TestSnapshotTruncatorUsesMinimumMarketIndex(t *testing.T) {
	journal, err := command.Open(t.TempDir(), wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()
	for i := 0; i < 3; i++ {
		future, err := journal.Append(context.Background(), command.Command{
			Kind:      command.KindPlaceMarket,
			Market:    string(MarketETH),
			OrderID:   engine.OrderID(i + 1),
			UserID:    int64(i + 1),
			Size:      1,
			Timestamp: int64(i + 1),
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := future.Wait(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	ethStore, err := snapshotstore.NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	btcStore, err := snapshotstore.NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	truncator := &snapshotTruncator{
		journal: journal,
		stores: map[Market]*snapshotstore.Store{
			MarketETH:     ethStore,
			Market("BTC"): btcStore,
		},
	}
	if err := ethStore.Write(snapshotstore.Snapshot{
		Market:   string(MarketETH),
		WALIndex: 2,
	}); err != nil {
		t.Fatal(err)
	}
	if err := truncator.afterCapture(snapshotstore.Snapshot{}); err != nil {
		t.Fatal(err)
	}
	base, err := journal.BaseIndex()
	if err != nil {
		t.Fatal(err)
	}
	if base != 0 {
		t.Fatalf("base advanced without all market snapshots: %d", base)
	}

	if err := btcStore.Write(snapshotstore.Snapshot{
		Market:   "BTC",
		WALIndex: 3,
	}); err != nil {
		t.Fatal(err)
	}
	if err := truncator.afterCapture(snapshotstore.Snapshot{}); err != nil {
		t.Fatal(err)
	}
	base, err = journal.BaseIndex()
	if err != nil {
		t.Fatal(err)
	}
	if base != 3 {
		t.Fatalf("base index = %d, want 3", base)
	}
}

func newPersistedTestExchange(t *testing.T, socket string) *Exchange {
	t.Helper()
	return newPersistedTestExchangeAt(t, t.TempDir(), socket)
}

func newPersistedTestExchangeWithInterval(t *testing.T, socket, interval string) *Exchange {
	t.Helper()
	return newPersistedTestExchangeAtWithInterval(t, t.TempDir(), socket, interval)
}

func newPersistedTestExchangeAt(t *testing.T, dataDir, socket string) *Exchange {
	t.Helper()
	return newPersistedTestExchangeAtWithInterval(t, dataDir, socket, "1h")
}

func newPersistedTestExchangeAtWithInterval(
	t *testing.T,
	dataDir string,
	socket string,
	interval string,
) *Exchange {
	t.Helper()
	t.Setenv("EXCHANGE_DATA_DIR", dataDir)
	t.Setenv("EXCHANGE_INGEST_SOCKET", socket)
	t.Setenv("EXCHANGE_SNAPSHOT_INTERVAL", interval)
	t.Setenv("EXCHANGE_WAL_SEGMENT_BYTES", "128")
	t.Setenv("SEQUENCER_NODE_ID", "3")
	users := userservice.NewService(userservice.NewMemoryStore())
	accounts := account.NewService()
	if _, err := users.Register(context.Background(), userservice.CreateInput{
		Username: "test_user",
		Email:    "test-user@example.com",
		Password: "correct-horse",
	}); err != nil {
		t.Fatal(err)
	}
	for _, userID := range []int64{1, 7} {
		for _, currency := range []string{assetETH, assetBTC, assetUSDT} {
			if _, err := accounts.EnsureAccount(context.Background(), userID, currency); err != nil {
				t.Fatal(err)
			}
			if _, err := accounts.Deposit(context.Background(), userID, currency, account.Amount(1_000_000_000_000)); err != nil {
				t.Fatal(err)
			}
		}
	}
	authService := newHTTPTestAuthService(t, users)
	ex, err := NewExchange(exchangePrivateKey, nil, users, accounts, authService)
	if err != nil {
		t.Fatal(err)
	}
	return ex
}

func waitFor(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatal("condition timed out")
		}
		time.Sleep(5 * time.Millisecond)
	}
}
