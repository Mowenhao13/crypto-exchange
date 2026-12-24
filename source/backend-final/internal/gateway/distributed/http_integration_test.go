package distributed

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/controlplane"
	gatewayserver "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/gateway/server"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/matchingrpc"
	"github.com/cloudwego/hertz/pkg/common/ut"
	"github.com/cloudwego/hertz/pkg/route"
)

func TestPlaceOrderHTTPSuccessUsingSonic(t *testing.T) {
	routes := &fakeRoutes{resp: matchingrpc.Response{Status: matchingrpc.StatusOK, OrderID: 99}}
	h := NewHandler(Config{RiskEnabled: false}, fakeControl{mode: controlplane.TradingModeNormal}, routes, nil, nil)
	resp := ut.PerformRequest(h.engine(), http.MethodPost, "/order", &ut.Body{
		Body: stringReader(`{"symbol":"BTC-USDT","user_id":7,"type":"LIMIT","bid":true,"price_ticks":50000,"qty_lots":3,"client_order_id":"c-1"}`),
		Len:  -1,
	}, ut.Header{Key: "Content-Type", Value: "application/json"})
	if resp.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", resp.Code, resp.Body.String())
	}
	if routes.req.Symbol != "BTC-USDT" || routes.req.ClientOrderID != "c-1" {
		t.Fatalf("unexpected matching request: %+v", routes.req)
	}
	var decoded matchingrpc.Response
	if err := json.Unmarshal(resp.Body.Bytes(), &decoded); err != nil || decoded.OrderID != 99 {
		t.Fatalf("unexpected response body=%s err=%v", resp.Body.String(), err)
	}
}

func TestCancelOrderHTTPUsesSymbolAlias(t *testing.T) {
	routes := &fakeRoutes{resp: matchingrpc.Response{Status: matchingrpc.StatusOK, OrderID: 7}}
	h := NewHandler(Config{RiskEnabled: false}, fakeControl{mode: controlplane.TradingModeNormal}, routes, nil, nil)
	resp := ut.PerformRequest(h.engine(), http.MethodDelete, "/order/7?market=BTC-USDT", nil)
	if resp.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", resp.Code, resp.Body.String())
	}
	if routes.req.Symbol != "BTC-USDT" || routes.req.Type != matchingrpc.CmdCancelOrder || routes.req.OrderID != 7 {
		t.Fatalf("unexpected cancel request: %+v", routes.req)
	}
}

func stringReader(s string) *strings.Reader { return strings.NewReader(s) }

func (h *Handler) engine() *route.Engine {
	e := gatewayserver.New(gatewayserver.Config{}).Engine
	e.POST("/order", h.PlaceOrder)
	e.DELETE("/order/:id", h.CancelOrder)
	return e
}
