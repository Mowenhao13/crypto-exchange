package httpapi

import (
	"encoding/json"
	"testing"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
)

func TestSequencerNodeID(t *testing.T) {
	tests := []struct {
		name    string
		value   string
		want    uint16
		wantErr bool
	}{
		{name: "default", value: "", want: 0},
		{name: "valid", value: "1023", want: 1023},
		{name: "too large", value: "1024", wantErr: true},
		{name: "negative", value: "-1", wantErr: true},
		{name: "not numeric", value: "node-a", wantErr: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv("SEQUENCER_NODE_ID", test.value)
			got, err := sequencerNodeID()
			if test.wantErr {
				if err == nil {
					t.Fatal("expected error")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got != test.want {
				t.Fatalf("got %d, want %d", got, test.want)
			}
		})
	}
}

func TestExchangeOrderPoolCapacity(t *testing.T) {
	tests := []struct {
		name    string
		value   string
		want    int
		wantErr bool
	}{
		{name: "default", value: "", want: defaultOrderPoolCapacity},
		{name: "valid", value: "1024", want: 1024},
		{name: "zero", value: "0", wantErr: true},
		{name: "negative", value: "-1", wantErr: true},
		{name: "not numeric", value: "orders", wantErr: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv("EXCHANGE_ORDER_POOL_CAPACITY", test.value)
			got, err := exchangeOrderPoolCapacity()
			if test.wantErr {
				if err == nil {
					t.Fatal("expected error")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got != test.want {
				t.Fatalf("got %d, want %d", got, test.want)
			}
		})
	}
}

func TestPlaceOrderResponseSerializesOrderIDAsString(t *testing.T) {
	response := PlaceOrderResponse{OrderID: engine.OrderID(1_234_567)}
	data, err := json.Marshal(response)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != `{"OrderID":"1234567"}` {
		t.Fatalf("unexpected JSON: %s", data)
	}
}
