package simulator

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestClientUsesAPIKeyAndChecksStatus(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/order" || r.Method != http.MethodPost {
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
		if got := r.Header.Get("X-API-Key"); got != "test-api-key" {
			t.Errorf("X-API-Key = %q", got)
		}
		if got := r.Header.Get("Content-Type"); got != "application/json" {
			t.Errorf("Content-Type = %q", got)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"OrderID":"123"}`))
	}))
	defer server.Close()

	previousEndpoint := Endpoint
	Endpoint = server.URL
	defer func() {
		Endpoint = previousEndpoint
	}()

	client := NewClientWithCredentials(server.Client(), "test-api-key", "")
	placed, err := client.PlaceMarketOrder(&PlaceOrderParams{
		UserID: 1,
		Bid:    true,
		Size:   1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if placed.OrderID.String() != "123" {
		t.Fatalf("order ID = %s", placed.OrderID)
	}
}

func TestClientRejectsMissingCredentialsAndReturnsAPIError(t *testing.T) {
	client := NewClientWithCredentials(http.DefaultClient, "", "")
	if client.Authenticated() {
		t.Fatal("client unexpectedly reports credentials")
	}
	if _, err := client.PlaceMarketOrder(&PlaceOrderParams{UserID: 1, Size: 1}); err == nil ||
		!strings.Contains(err.Error(), "no API credentials") {
		t.Fatalf("missing credentials error = %v", err)
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"Error":"unauthorized"}`))
	}))
	defer server.Close()

	previousEndpoint := Endpoint
	Endpoint = server.URL
	defer func() {
		Endpoint = previousEndpoint
	}()

	client = NewClientWithCredentials(server.Client(), "test-api-key", "")
	if _, err := client.PlaceMarketOrder(&PlaceOrderParams{UserID: 1, Size: 1}); err == nil ||
		!strings.Contains(err.Error(), "unauthorized") {
		t.Fatalf("api error = %v", err)
	}
}
