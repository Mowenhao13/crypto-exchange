package httpapi

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/auth"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/marketdata"
	"github.com/labstack/echo/v4"
)

func TestExchangeRoutesMatchingEventsToMarketData(t *testing.T) {
	ex := newPersistedTestExchange(t, "off")
	defer ex.Close()

	e := echo.New()
	e.HTTPErrorHandler = httpErrorHandler
	e.POST("/order", EchoAdapter{}.Wrap(ex.authorized(auth.PermissionOrderWrite, ex.handlePlaceOrder)))
	e.GET("/market/:market/snapshot", EchoAdapter{}.Wrap(ex.handleMarketSnapshot))

	token := issueTestBearerToken(t, ex, 1)
	response := performRequestWithHeaders(e, http.MethodPost, "/order", `{
		"UserID": 1,
		"Type": "LIMIT",
		"Bid": true,
		"Size": 2,
		"Price": 9000,
		"Market": "ETH"
	}`, map[string]string{
		echo.HeaderAuthorization: "Bearer " + token,
	})
	if response.Code != http.StatusOK {
		t.Fatalf("place order status %d body %s", response.Code, response.Body.String())
	}

	waitFor(t, func() bool {
		snapshot, ok := ex.marketData.Snapshot(string(MarketETH), 10)
		return ok && len(snapshot.Bids) == 1 && snapshot.Bids[0].Price == 900_000_000_000
	})

	response = performRequest(e, http.MethodGet, "/market/ETH/snapshot?depth=10", "")
	if response.Code != http.StatusOK {
		t.Fatalf("snapshot status %d body %s", response.Code, response.Body.String())
	}
	var snapshot marketdata.WireSnapshot
	if err := json.NewDecoder(response.Body).Decode(&snapshot); err != nil {
		t.Fatal(err)
	}
	if snapshot.Market != string(MarketETH) {
		t.Fatalf("market = %q", snapshot.Market)
	}
	if len(snapshot.Bids) != 1 ||
		snapshot.Bids[0].Price != "9000.00000000" ||
		snapshot.Bids[0].Quantity != "2.00000000" {
		t.Fatalf("unexpected snapshot bids: %+v", snapshot.Bids)
	}
	if snapshot.Ticker.BestBid != "9000.00000000" {
		t.Fatalf("best bid = %v", snapshot.Ticker.BestBid)
	}
}

func TestMarketSnapshotRejectsInvalidDepth(t *testing.T) {
	ex := newOrderTestExchange(t)
	e := echo.New()
	e.GET("/market/:market/snapshot", EchoAdapter{}.Wrap(ex.handleMarketSnapshot))

	response := performRequest(e, http.MethodGet, "/market/ETH/snapshot?depth=101", "")
	if response.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusBadRequest)
	}
}
