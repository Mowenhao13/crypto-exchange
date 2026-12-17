package httpapi

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/auth"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	userservice "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/user"
	"github.com/labstack/echo/v4"
)

func TestLimitOrderFreezesFundsAndCancelUnfreezesRemainder(t *testing.T) {
	ex := newOrderTestExchange(t)
	e := echo.New()
	e.POST("/order", EchoAdapter{}.Wrap(ex.authorized(auth.PermissionOrderWrite, ex.handlePlaceOrder)))
	e.DELETE("/order/:id", EchoAdapter{}.Wrap(ex.authorized(auth.PermissionOrderWrite, ex.cancelOrder)))

	user, err := ex.users.Register(context.Background(), userservice.CreateInput{
		Username: "trader",
		Email:    "trader@example.com",
		Password: "correct-horse",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ex.accounts.EnsureAccount(context.Background(), user.ID, assetUSDT); err != nil {
		t.Fatal(err)
	}
	if _, err := ex.accounts.Deposit(context.Background(), user.ID, assetUSDT, 1_000_000_000); err != nil {
		t.Fatal(err)
	}

	response := performAuthenticatedRequest(t, e, ex, user.ID, http.MethodPost, "/order", `{
		"Type": "LIMIT",
		"Bid": true,
		"Size": 2,
		"Price": 100,
		"Market": "ETH"
	}`)
	if response.Code != http.StatusOK {
		t.Fatalf("place order status: got %d body %s", response.Code, response.Body.String())
	}
	var placed PlaceOrderResponse
	decodeResponse(t, response, &placed)

	balance := mustHTTPBalance(t, ex, user.ID, assetUSDT)
	assertHTTPBalance(t, balance.Available, 800_000_000)
	assertHTTPBalance(t, balance.Frozen, 200_000_000)

	response = performAuthenticatedRequest(
		t,
		e,
		ex,
		user.ID,
		http.MethodDelete,
		"/order/"+placed.OrderID.String()+"?userID=2",
		"",
	)
	if response.Code != http.StatusForbidden {
		t.Fatalf("owner check status: got %d body %s", response.Code, response.Body.String())
	}
	balance = mustHTTPBalance(t, ex, user.ID, assetUSDT)
	assertHTTPBalance(t, balance.Frozen, 200_000_000)

	response = performAuthenticatedRequest(
		t,
		e,
		ex,
		user.ID,
		http.MethodDelete,
		"/order/"+placed.OrderID.String()+"?userID=1",
		"",
	)
	if response.Code != http.StatusOK {
		t.Fatalf("cancel status: got %d body %s", response.Code, response.Body.String())
	}
	balance = mustHTTPBalance(t, ex, user.ID, assetUSDT)
	assertHTTPBalance(t, balance.Available, 1_000_000_000)
	assertHTTPBalance(t, balance.Frozen, 0)
	if _, ok := ex.orderbooks[MarketETH].OpenOrder(placed.OrderID); ok {
		t.Fatal("canceled order is still open")
	}
}

func TestOrderRejectsMismatchedAuthenticatedUser(t *testing.T) {
	ex := newOrderTestExchange(t)
	e := echo.New()
	e.POST("/order", EchoAdapter{}.Wrap(ex.authorized(auth.PermissionOrderWrite, ex.handlePlaceOrder)))

	first, err := ex.users.Register(context.Background(), userservice.CreateInput{
		Username: "first",
		Email:    "first@example.com",
		Password: "correct-horse",
	})
	if err != nil {
		t.Fatal(err)
	}
	second, err := ex.users.Register(context.Background(), userservice.CreateInput{
		Username: "second",
		Email:    "second@example.com",
		Password: "correct-horse",
	})
	if err != nil {
		t.Fatal(err)
	}

	response := performAuthenticatedRequest(
		t,
		e,
		ex,
		first.ID,
		http.MethodPost,
		"/order",
		`{
			"UserID": `+strconv.FormatInt(second.ID, 10)+`,
			"Type": "LIMIT",
			"Bid": true,
			"Size": 1,
			"Price": 100,
			"Market": "ETH"
		}`,
	)
	if response.Code != http.StatusForbidden {
		t.Fatalf("impersonated order status: got %d body %s", response.Code, response.Body.String())
	}
	if ex.orderbooks[MarketETH].ActiveOrderCount() != 0 {
		t.Fatal("impersonated order entered the orderbook")
	}
}

func TestLimitOrderRejectsInsufficientFrozenFunds(t *testing.T) {
	ex := newOrderTestExchange(t)
	e := echo.New()
	e.POST("/order", EchoAdapter{}.Wrap(ex.authorized(auth.PermissionOrderWrite, ex.handlePlaceOrder)))

	user, err := ex.users.Register(context.Background(), userservice.CreateInput{
		Username: "trader",
		Email:    "trader@example.com",
		Password: "correct-horse",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ex.accounts.EnsureAccount(context.Background(), user.ID, assetUSDT); err != nil {
		t.Fatal(err)
	}
	if _, err := ex.accounts.Deposit(context.Background(), user.ID, assetUSDT, 100); err != nil {
		t.Fatal(err)
	}

	response := performAuthenticatedRequest(t, e, ex, user.ID, http.MethodPost, "/order", `{
		"UserID": 1,
		"Type": "LIMIT",
		"Bid": true,
		"Size": 1,
		"Price": 100,
		"Market": "ETH"
	}`)
	if response.Code != http.StatusConflict {
		t.Fatalf("insufficient funds status: got %d body %s", response.Code, response.Body.String())
	}
	if ex.orderbooks[MarketETH].ActiveOrderCount() != 0 {
		t.Fatal("rejected order entered the orderbook")
	}
}

func TestMatchedOrdersSettleFrozenBalances(t *testing.T) {
	ex := newOrderTestExchange(t)
	e := echo.New()
	e.POST("/order", EchoAdapter{}.Wrap(ex.authorized(auth.PermissionOrderWrite, ex.handlePlaceOrder)))

	seller, err := ex.users.Register(context.Background(), userservice.CreateInput{
		Username: "seller",
		Email:    "seller@example.com",
		Password: "correct-horse",
	})
	if err != nil {
		t.Fatal(err)
	}
	buyer, err := ex.users.Register(context.Background(), userservice.CreateInput{
		Username: "buyer",
		Email:    "buyer@example.com",
		Password: "correct-horse",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ex.accounts.EnsureAccount(context.Background(), seller.ID, assetETH); err != nil {
		t.Fatal(err)
	}
	if _, err := ex.accounts.Deposit(context.Background(), seller.ID, assetETH, 200_000_000); err != nil {
		t.Fatal(err)
	}
	if _, err := ex.accounts.EnsureAccount(context.Background(), buyer.ID, assetUSDT); err != nil {
		t.Fatal(err)
	}
	if _, err := ex.accounts.Deposit(context.Background(), buyer.ID, assetUSDT, 200_000_000); err != nil {
		t.Fatal(err)
	}

	response := performAuthenticatedRequest(t, e, ex, seller.ID, http.MethodPost, "/order", `{
		"UserID": 1,
		"Type": "LIMIT",
		"Bid": false,
		"Size": 1,
		"Price": 100,
		"Market": "ETH"
	}`)
	if response.Code != http.StatusOK {
		t.Fatalf("place ask status: got %d body %s", response.Code, response.Body.String())
	}
	response = performAuthenticatedRequest(t, e, ex, buyer.ID, http.MethodPost, "/order", `{
		"UserID": 2,
		"Type": "LIMIT",
		"Bid": true,
		"Size": 1,
		"Price": 100,
		"Market": "ETH"
	}`)
	if response.Code != http.StatusOK {
		t.Fatalf("place bid status: got %d body %s", response.Code, response.Body.String())
	}

	sellerETH := mustHTTPBalance(t, ex, seller.ID, assetETH)
	sellerUSDT := mustHTTPBalance(t, ex, seller.ID, assetUSDT)
	buyerETH := mustHTTPBalance(t, ex, buyer.ID, assetETH)
	buyerUSDT := mustHTTPBalance(t, ex, buyer.ID, assetUSDT)
	assertHTTPBalance(t, sellerETH.Available, 100_000_000)
	assertHTTPBalance(t, sellerETH.Frozen, 0)
	assertHTTPBalance(t, sellerUSDT.Available, 100_000_000)
	assertHTTPBalance(t, buyerETH.Available, 100_000_000)
	assertHTTPBalance(t, buyerUSDT.Available, 100_000_000)
	assertHTTPBalance(t, buyerUSDT.Frozen, 0)
	if ex.orderbooks[MarketETH].ActiveOrderCount() != 0 {
		t.Fatal("fully matched orders are still active")
	}
	if len(ex.orderIndex.UserOrders(seller.ID)) != 0 ||
		len(ex.orderIndex.UserOrders(buyer.ID)) != 0 {
		t.Fatal("fully matched orders remain in the user order index")
	}
}

func TestUnifiedSettlementMatchesAndUpdatesBalances(t *testing.T) {
	ex := newOrderTestExchange(t)
	e := echo.New()
	e.POST("/order", EchoAdapter{}.Wrap(ex.authorized(auth.PermissionOrderWrite, ex.handlePlaceOrder)))

	seller, err := ex.users.Register(context.Background(), userservice.CreateInput{
		Username: "async_seller",
		Email:    "async-seller@example.com",
		Password: "correct-horse",
	})
	if err != nil {
		t.Fatal(err)
	}
	buyer, err := ex.users.Register(context.Background(), userservice.CreateInput{
		Username: "async_buyer",
		Email:    "async-buyer@example.com",
		Password: "correct-horse",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ex.accounts.EnsureAccounts(
		context.Background(),
		seller.ID,
		assetETH,
		assetUSDT,
	); err != nil {
		t.Fatal(err)
	}
	if _, err := ex.accounts.Deposit(context.Background(), seller.ID, assetETH, 200_000_000); err != nil {
		t.Fatal(err)
	}
	if _, err := ex.accounts.EnsureAccounts(
		context.Background(),
		buyer.ID,
		assetETH,
		assetUSDT,
	); err != nil {
		t.Fatal(err)
	}
	if _, err := ex.accounts.Deposit(context.Background(), buyer.ID, assetUSDT, 200_000_000); err != nil {
		t.Fatal(err)
	}

	response := performAuthenticatedRequest(t, e, ex, seller.ID, http.MethodPost, "/order", `{
		"UserID": 1,
		"Type": "LIMIT",
		"Bid": false,
		"Size": 1,
		"Price": 100,
		"Market": "ETH"
	}`)
	if response.Code != http.StatusOK {
		t.Fatalf("place ask status: got %d body %s", response.Code, response.Body.String())
	}
	response = performAuthenticatedRequest(t, e, ex, buyer.ID, http.MethodPost, "/order", `{
		"UserID": 2,
		"Type": "LIMIT",
		"Bid": true,
		"Size": 1,
		"Price": 100,
		"Market": "ETH"
	}`)
	if response.Code != http.StatusOK {
		t.Fatalf("place bid status: got %d body %s", response.Code, response.Body.String())
	}

	waitFor(t, func() bool {
		sellerETH, err := ex.accounts.Balance(context.Background(), seller.ID, assetETH)
		if err != nil {
			return false
		}
		buyerUSDT, err := ex.accounts.Balance(context.Background(), buyer.ID, assetUSDT)
		if err != nil {
			return false
		}
		return sellerETH.Available == 100_000_000 &&
			sellerETH.Frozen == 0 &&
			buyerUSDT.Available == 100_000_000 &&
			buyerUSDT.Frozen == 0
	})
}

func TestCancelPartiallyFilledOrderReleasesOnlyRemainder(t *testing.T) {
	ex := newOrderTestExchange(t)
	e := echo.New()
	e.POST("/order", EchoAdapter{}.Wrap(ex.authorized(auth.PermissionOrderWrite, ex.handlePlaceOrder)))
	e.DELETE("/order/:id", EchoAdapter{}.Wrap(ex.authorized(auth.PermissionOrderWrite, ex.cancelOrder)))

	seller, err := ex.users.Register(context.Background(), userservice.CreateInput{
		Username: "seller",
		Email:    "seller@example.com",
		Password: "correct-horse",
	})
	if err != nil {
		t.Fatal(err)
	}
	buyer, err := ex.users.Register(context.Background(), userservice.CreateInput{
		Username: "buyer",
		Email:    "buyer@example.com",
		Password: "correct-horse",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ex.accounts.EnsureAccount(context.Background(), seller.ID, assetETH); err != nil {
		t.Fatal(err)
	}
	if _, err := ex.accounts.Deposit(context.Background(), seller.ID, assetETH, 200_000_000); err != nil {
		t.Fatal(err)
	}
	if _, err := ex.accounts.EnsureAccount(context.Background(), buyer.ID, assetUSDT); err != nil {
		t.Fatal(err)
	}
	if _, err := ex.accounts.Deposit(context.Background(), buyer.ID, assetUSDT, 200_000_000); err != nil {
		t.Fatal(err)
	}

	response := performAuthenticatedRequest(t, e, ex, seller.ID, http.MethodPost, "/order", `{
		"UserID": 1,
		"Type": "LIMIT",
		"Bid": false,
		"Size": 2,
		"Price": 100,
		"Market": "ETH"
	}`)
	if response.Code != http.StatusOK {
		t.Fatalf("place ask status: got %d body %s", response.Code, response.Body.String())
	}
	var ask PlaceOrderResponse
	decodeResponse(t, response, &ask)

	response = performAuthenticatedRequest(t, e, ex, buyer.ID, http.MethodPost, "/order", `{
		"UserID": 2,
		"Type": "LIMIT",
		"Bid": true,
		"Size": 1,
		"Price": 100,
		"Market": "ETH"
	}`)
	if response.Code != http.StatusOK {
		t.Fatalf("place bid status: got %d body %s", response.Code, response.Body.String())
	}

	response = performAuthenticatedRequest(
		t,
		e,
		ex,
		seller.ID,
		http.MethodDelete,
		"/order/"+ask.OrderID.String()+"?userID=1",
		"",
	)
	if response.Code != http.StatusOK {
		t.Fatalf("cancel status: got %d body %s", response.Code, response.Body.String())
	}

	sellerETH := mustHTTPBalance(t, ex, seller.ID, assetETH)
	sellerUSDT := mustHTTPBalance(t, ex, seller.ID, assetUSDT)
	assertHTTPBalance(t, sellerETH.Available, 100_000_000)
	assertHTTPBalance(t, sellerETH.Frozen, 0)
	assertHTTPBalance(t, sellerUSDT.Available, 100_000_000)
	if ex.orderbooks[MarketETH].ActiveOrderCount() != 0 {
		t.Fatal("partially filled order was not removed")
	}
}

func TestMarketOrderPartialFillChargesOnlyFilledAmount(t *testing.T) {
	ex := newOrderTestExchange(t)
	e := echo.New()
	e.POST("/order", EchoAdapter{}.Wrap(ex.authorized(auth.PermissionOrderWrite, ex.handlePlaceOrder)))

	seller, err := ex.users.Register(context.Background(), userservice.CreateInput{
		Username: "seller",
		Email:    "seller@example.com",
		Password: "correct-horse",
	})
	if err != nil {
		t.Fatal(err)
	}
	buyer, err := ex.users.Register(context.Background(), userservice.CreateInput{
		Username: "buyer",
		Email:    "buyer@example.com",
		Password: "correct-horse",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ex.accounts.EnsureAccount(context.Background(), seller.ID, assetETH); err != nil {
		t.Fatal(err)
	}
	if _, err := ex.accounts.Deposit(context.Background(), seller.ID, assetETH, 200_000_000); err != nil {
		t.Fatal(err)
	}
	if _, err := ex.accounts.EnsureAccount(context.Background(), buyer.ID, assetUSDT); err != nil {
		t.Fatal(err)
	}
	if _, err := ex.accounts.Deposit(context.Background(), buyer.ID, assetUSDT, 1_000_000_000); err != nil {
		t.Fatal(err)
	}

	response := performAuthenticatedRequest(t, e, ex, seller.ID, http.MethodPost, "/order", `{
		"UserID": 1,
		"Type": "LIMIT",
		"Bid": false,
		"Size": 1,
		"Price": 100,
		"Market": "ETH"
	}`)
	if response.Code != http.StatusOK {
		t.Fatalf("place ask status: got %d body %s", response.Code, response.Body.String())
	}
	response = performAuthenticatedRequest(t, e, ex, buyer.ID, http.MethodPost, "/order", `{
		"UserID": 2,
		"Type": "MARKET",
		"Bid": true,
		"Size": 2,
		"ProtectionPrice": 200,
		"Market": "ETH"
	}`)
	if response.Code != http.StatusOK {
		t.Fatalf("place market order status: got %d body %s", response.Code, response.Body.String())
	}

	sellerETH := mustHTTPBalance(t, ex, seller.ID, assetETH)
	sellerUSDT := mustHTTPBalance(t, ex, seller.ID, assetUSDT)
	buyerETH := mustHTTPBalance(t, ex, buyer.ID, assetETH)
	buyerUSDT := mustHTTPBalance(t, ex, buyer.ID, assetUSDT)
	assertHTTPBalance(t, sellerETH.Available, 100_000_000)
	assertHTTPBalance(t, sellerETH.Frozen, 0)
	assertHTTPBalance(t, sellerUSDT.Available, 100_000_000)
	assertHTTPBalance(t, buyerETH.Available, 100_000_000)
	assertHTTPBalance(t, buyerUSDT.Available, 900_000_000)
	assertHTTPBalance(t, buyerUSDT.Frozen, 0)
	if ex.orderbooks[MarketETH].ActiveOrderCount() != 0 {
		t.Fatal("partially filled market order rested or left maker active")
	}
}

func TestMarketQuoteOrderChargesActualQuoteAndReleasesReserve(t *testing.T) {
	ex := newOrderTestExchange(t)
	e := echo.New()
	e.POST("/order", EchoAdapter{}.Wrap(ex.authorized(auth.PermissionOrderWrite, ex.handlePlaceOrder)))

	seller, err := ex.users.Register(context.Background(), userservice.CreateInput{
		Username: "seller",
		Email:    "seller@example.com",
		Password: "correct-horse",
	})
	if err != nil {
		t.Fatal(err)
	}
	buyer, err := ex.users.Register(context.Background(), userservice.CreateInput{
		Username: "buyer",
		Email:    "buyer@example.com",
		Password: "correct-horse",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ex.accounts.EnsureAccount(context.Background(), seller.ID, assetETH); err != nil {
		t.Fatal(err)
	}
	if _, err := ex.accounts.Deposit(context.Background(), seller.ID, assetETH, 100_000_000); err != nil {
		t.Fatal(err)
	}
	if _, err := ex.accounts.EnsureAccount(context.Background(), buyer.ID, assetUSDT); err != nil {
		t.Fatal(err)
	}
	if _, err := ex.accounts.Deposit(context.Background(), buyer.ID, assetUSDT, 1_000_000_000); err != nil {
		t.Fatal(err)
	}

	response := performAuthenticatedRequest(t, e, ex, seller.ID, http.MethodPost, "/order", `{
		"UserID": 1,
		"Type": "LIMIT",
		"Bid": false,
		"Size": 1,
		"Price": 100,
		"Market": "ETH"
	}`)
	if response.Code != http.StatusOK {
		t.Fatalf("place ask status: got %d body %s", response.Code, response.Body.String())
	}
	response = performAuthenticatedRequest(t, e, ex, buyer.ID, http.MethodPost, "/order", `{
		"UserID": 2,
		"Type": "MARKET",
		"Bid": true,
		"Size": 250,
		"QuantityUnit": "QUOTE",
		"ProtectionPrice": 105,
		"Market": "ETH"
	}`)
	if response.Code != http.StatusOK {
		t.Fatalf("place quote market order status: got %d body %s", response.Code, response.Body.String())
	}

	buyerETH := mustHTTPBalance(t, ex, buyer.ID, assetETH)
	buyerUSDT := mustHTTPBalance(t, ex, buyer.ID, assetUSDT)
	assertHTTPBalance(t, buyerETH.Available, 100_000_000)
	assertHTTPBalance(t, buyerUSDT.Available, 900_000_000)
	assertHTTPBalance(t, buyerUSDT.Frozen, 0)
}

func TestLimitFOKUnfillableReleasesReservation(t *testing.T) {
	ex := newOrderTestExchange(t)
	e := echo.New()
	e.POST("/order", EchoAdapter{}.Wrap(ex.authorized(auth.PermissionOrderWrite, ex.handlePlaceOrder)))

	seller, err := ex.users.Register(context.Background(), userservice.CreateInput{
		Username: "seller",
		Email:    "seller@example.com",
		Password: "correct-horse",
	})
	if err != nil {
		t.Fatal(err)
	}
	buyer, err := ex.users.Register(context.Background(), userservice.CreateInput{
		Username: "buyer",
		Email:    "buyer@example.com",
		Password: "correct-horse",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ex.accounts.EnsureAccount(context.Background(), seller.ID, assetETH); err != nil {
		t.Fatal(err)
	}
	if _, err := ex.accounts.Deposit(context.Background(), seller.ID, assetETH, 100_000_000); err != nil {
		t.Fatal(err)
	}
	if _, err := ex.accounts.EnsureAccount(context.Background(), buyer.ID, assetUSDT); err != nil {
		t.Fatal(err)
	}
	if _, err := ex.accounts.Deposit(context.Background(), buyer.ID, assetUSDT, 1_000_000_000); err != nil {
		t.Fatal(err)
	}

	response := performAuthenticatedRequest(t, e, ex, seller.ID, http.MethodPost, "/order", `{
		"UserID": 1,
		"Type": "LIMIT",
		"Bid": false,
		"Size": 1,
		"Price": 100,
		"Market": "ETH"
	}`)
	if response.Code != http.StatusOK {
		t.Fatalf("place ask status: got %d body %s", response.Code, response.Body.String())
	}
	response = performAuthenticatedRequest(t, e, ex, buyer.ID, http.MethodPost, "/order", `{
		"UserID": 2,
		"Type": "LIMIT",
		"Bid": true,
		"Size": 2,
		"Price": 101,
		"TimeInForce": "FOK",
		"Market": "ETH"
	}`)
	if response.Code != http.StatusOK {
		t.Fatalf("place FOK status: got %d body %s", response.Code, response.Body.String())
	}

	waitFor(t, func() bool {
		balance, err := ex.accounts.Balance(context.Background(), buyer.ID, assetUSDT)
		return err == nil && balance.Frozen == 0
	})
	buyerUSDT := mustHTTPBalance(t, ex, buyer.ID, assetUSDT)
	assertHTTPBalance(t, buyerUSDT.Available, 1_000_000_000)
	if ex.orderbooks[MarketETH].ActiveOrderCount() != 1 {
		t.Fatal("unfillable FOK mutated the orderbook")
	}
	if len(ex.orderIndex.UserOrders(buyer.ID)) != 0 {
		t.Fatal("expired FOK remained in user order index")
	}
}

func TestExplicitInstrumentMarketsUseIndependentAssets(t *testing.T) {
	assets, err := assetsForMarket(Market("AAPL-USDT"))
	if err != nil {
		t.Fatal(err)
	}
	if assets.Base != "AAPL" || assets.Quote != "USDT" {
		t.Fatalf("unexpected AAPL assets: %+v", assets)
	}
	assets, err = assetsForMarket(Market("MSFT-USDT"))
	if err != nil {
		t.Fatal(err)
	}
	if assets.Base != "MSFT" || assets.Quote != "USDT" {
		t.Fatalf("unexpected MSFT assets: %+v", assets)
	}
}

func TestExchangeMarketsCanBeConfigured(t *testing.T) {
	t.Setenv("EXCHANGE_MARKETS", "aapl-usdt, MSFT-USDT,AAPL-USDT")
	markets, err := exchangeMarkets()
	if err != nil {
		t.Fatal(err)
	}
	if got, want := len(markets), 2; got != want {
		t.Fatalf("markets=%v want %d", markets, want)
	}
	if markets[0] != Market("AAPL-USDT") || markets[1] != Market("MSFT-USDT") {
		t.Fatalf("unexpected markets: %v", markets)
	}
}

func TestExchangeMarketsCanBeLoadedFromFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "markets.list")
	if err := os.WriteFile(path, []byte("# nasdaq\nAAPL-USDT\nMSFT-USDT\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("EXCHANGE_MARKETS", "")
	t.Setenv("EXCHANGE_MARKETS_FILE", path)
	markets, err := exchangeMarkets()
	if err != nil {
		t.Fatal(err)
	}
	if len(markets) != 2 || markets[0] != "AAPL-USDT" || markets[1] != "MSFT-USDT" {
		t.Fatalf("unexpected markets: %v", markets)
	}
}

func TestDynamicInstrumentMarketCanPlaceOrder(t *testing.T) {
	t.Setenv("EXCHANGE_MARKETS", "AAPL-USDT")
	ex := newOrderTestExchange(t)
	e := echo.New()
	e.POST("/order", EchoAdapter{}.Wrap(ex.authorized(auth.PermissionOrderWrite, ex.handlePlaceOrder)))

	user, err := ex.users.Register(context.Background(), userservice.CreateInput{
		Username: "aapl_trader",
		Email:    "aapl-trader@example.com",
		Password: "correct-horse",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ex.accounts.EnsureAccounts(context.Background(), user.ID, "AAPL", "USDT"); err != nil {
		t.Fatal(err)
	}
	if _, err := ex.accounts.Deposit(context.Background(), user.ID, "USDT", 1_000_000_000); err != nil {
		t.Fatal(err)
	}

	response := performAuthenticatedRequest(t, e, ex, user.ID, http.MethodPost, "/order", `{
		"Type": "LIMIT",
		"Bid": true,
		"Size": 1,
		"Price": 100,
		"Market": "AAPL-USDT"
	}`)
	if response.Code != http.StatusOK {
		t.Fatalf("place AAPL order status: got %d body %s", response.Code, response.Body.String())
	}
	book := ex.orderbooks[Market("AAPL-USDT")]
	if book == nil {
		t.Fatal("AAPL book was not created")
	}
	if book.ActiveOrderCount() != 1 {
		t.Fatalf("AAPL book active orders=%d", book.ActiveOrderCount())
	}
}

func TestSeedCurrenciesIncludeInstrumentAssets(t *testing.T) {
	eth := engine.NewOrderbook()
	currencies := seedCurrencies(map[Market]*engine.Orderbook{
		Market("AAPL-USDT"): eth,
		Market("MSFT-USDT"): eth,
	})
	joined := strings.Join(currencies, ",")
	for _, want := range []string{"AAPL", "MSFT", "USDT"} {
		if !strings.Contains(joined, want) {
			t.Fatalf("seed currencies=%v missing %s", currencies, want)
		}
	}
}

func TestSeedCurrenciesCanSkipLargeMarketAssetSet(t *testing.T) {
	t.Setenv("EXCHANGE_SEED_MARKET_ASSETS", "false")
	book := engine.NewOrderbook()
	currencies := seedCurrencies(map[Market]*engine.Orderbook{
		Market("AAPL-USDT"): book,
		Market("MSFT-USDT"): book,
	})
	joined := strings.Join(currencies, ",")
	if strings.Contains(joined, "AAPL") || strings.Contains(joined, "MSFT") {
		t.Fatalf("unexpected market assets in seed set: %v", currencies)
	}
	if !strings.Contains(joined, "USDT") {
		t.Fatalf("quote asset missing from seed set: %v", currencies)
	}
}

func TestResolvedMarketProtectionDefaultsToFivePercent(t *testing.T) {
	book := engine.NewOrderbook()
	if _, err := book.PlaceLimitOrder(100, engine.NewOrderWithID(1, 1, 1, false, 1)); err != nil {
		t.Fatal(err)
	}
	if _, err := book.PlaceLimitOrder(90, engine.NewOrderWithID(2, 2, 1, true, 2)); err != nil {
		t.Fatal(err)
	}

	if got := resolvedMarketProtection(book, true, 0); got != 105 {
		t.Fatalf("buy protection = %v, want 105", got)
	}
	if got := resolvedMarketProtection(book, false, 0); got != 85 {
		t.Fatalf("sell protection = %v, want 85", got)
	}
	if got := resolvedMarketProtection(book, true, 110); got != 110 {
		t.Fatalf("explicit protection = %v, want 110", got)
	}
}

func newOrderTestExchange(t *testing.T) *Exchange {
	t.Helper()
	t.Setenv("EXCHANGE_DATA_DIR", t.TempDir())
	t.Setenv("EXCHANGE_INGEST_SOCKET", "off")
	t.Setenv("EXCHANGE_SNAPSHOT_INTERVAL", "1h")
	users := userservice.NewService(userservice.NewMemoryStore())
	accounts := account.NewService()
	authService := newHTTPTestAuthService(t, users)
	ex, err := NewExchange(exchangePrivateKey, nil, users, accounts, authService)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := ex.Close(); err != nil {
			t.Errorf("close exchange: %v", err)
		}
	})
	return ex
}

func mustHTTPBalance(t *testing.T, ex *Exchange, userID int64, currency string) account.BalanceSnapshot {
	t.Helper()
	balance, err := ex.accounts.Balance(context.Background(), userID, currency)
	if err != nil {
		t.Fatal(err)
	}
	return balance
}

func assertHTTPBalance(t *testing.T, got, want account.Amount) {
	t.Helper()
	if got != want {
		t.Fatalf("unexpected balance: got %d want %d", got, want)
	}
}
