package distributed

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/bytedance/sonic"
)

// Requests containing numeric/string variants stress Sonic's handling of the
// custom UnmarshalJSON path used by the gateway DTO.
func TestSonicMatchesEncodingJSONForPlaceOrder(t *testing.T) {
	inputs := []string{
		`{"symbol":"BTC-USDT","user_id":7,"type":"LIMIT","bid":true,"price_ticks":50000,"qty_lots":3,"client_order_id":"c-1"}`,
		`{"market":"ETH-USDT","userID":8,"type":"MARKET","bid":false,"price":"123","size":"4","clientOrderId":"c-2"}`,
		`{"symbol":"BTC-USDT","user_id":"9","type":"LIMIT","bid":true,"price_ticks":"50000","qty_lots":"3"}`,
		`{"symbol":"BTC-USDT","user_id":9.5,"type":"LIMIT","bid":true,"price_ticks":50000,"qty_lots":3}`,
		`{"symbol":"BTC-USDT","user_id":"not-a-number","type":"LIMIT","bid":true,"price_ticks":50000,"qty_lots":3}`,
	}
	for _, input := range inputs {
		var viaStd PlaceOrderRequest
		stdErr := json.Unmarshal([]byte(input), &viaStd)
		var viaSonic PlaceOrderRequest
		sonicErr := sonic.Unmarshal([]byte(input), &viaSonic)
		if (stdErr == nil) != (sonicErr == nil) {
			t.Fatalf("error mismatch input=%s std=%v sonic=%v", input, stdErr, sonicErr)
		}
		if stdErr == nil && !reflect.DeepEqual(viaStd, viaSonic) {
			t.Fatalf("std=%+v sonic=%+v", viaStd, viaSonic)
		}
	}
}
