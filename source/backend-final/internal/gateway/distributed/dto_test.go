package distributed

import (
	"encoding/json"
	"testing"
)

func TestPlaceOrderRequestAcceptsLegacyAndCanonicalFields(t *testing.T) {
	var req PlaceOrderRequest
	err := json.Unmarshal([]byte(`{"market":"BTC-USDT","userID":7,"type":"LIMIT","bid":true,"price":50000,"size":3,"clientOrderId":"c-1"}`), &req)
	if err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if req.Symbol != "BTC-USDT" || req.UserID != 7 || req.PriceTicks != 50000 || req.QtyLots != 3 || req.ClientOrderID != "c-1" {
		t.Fatalf("unexpected DTO: %+v", req)
	}
	if err := req.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
}

func TestPlaceOrderRequestValidation(t *testing.T) {
	for _, body := range []PlaceOrderRequest{
		{Symbol: "", QtyLots: 1},
		{Symbol: "BTC-USDT", QtyLots: 0},
		{Symbol: "BTC-USDT", QtyLots: 1, PriceTicks: -1},
	} {
		if err := body.Validate(); err == nil {
			t.Fatalf("expected validation error for %+v", body)
		}
	}
}
