package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"github.com/cloudwego/hertz/pkg/app/server"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/auth"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/privatedata"
	"github.com/gorilla/websocket"
)

func TestPrivateWebSocketRequiresAuthentication(t *testing.T) {
	ex := newPersistedTestExchange(t, "off")
	defer ex.Close()

	server := startHertzTestServer(t, func(h *server.Hertz) { ex.registerRoutes(h) })
	defer server.closeFn()

	url := "ws" + strings.TrimPrefix(server.URL, "http") + "/ws/private"
	connection, response, err := websocket.DefaultDialer.Dial(url, nil)
	if err == nil {
		connection.Close()
		t.Fatal("unauthenticated WebSocket connected")
	}
	if response == nil || response.StatusCode != http.StatusUnauthorized {
		t.Fatalf("handshake response = %#v, want 401", response)
	}
	response.Body.Close()
}

func TestPrivateWebSocketStreamsOrdersTradesAndBalances(t *testing.T) {
	ex := newPersistedTestExchange(t, "off")
	defer ex.Close()

	buyer := registerHTTPTestUser(t, ex, "ws_buyer", "ws-buyer@example.com")
	if _, err := ex.accounts.EnsureAccount(context.Background(), buyer.ID, assetUSDT); err != nil {
		t.Fatal(err)
	}
	if _, err := ex.accounts.Deposit(
		context.Background(),
		buyer.ID,
		assetUSDT,
		account.Amount(200_000_000),
	); err != nil {
		t.Fatal(err)
	}

	server := startHertzTestServer(t, func(h *server.Hertz) { ex.registerRoutes(h) })
	defer server.closeFn()

	sellerConnection := dialPrivateWebSocket(
		t,
		server.URL,
		issueTestBearerToken(t, ex, 1),
		"orders,trades,balances",
	)
	defer sellerConnection.Close()
	buyerConnection := dialPrivateWebSocket(
		t,
		server.URL,
		issueTestBearerToken(t, ex, buyer.ID),
		"orders,trades,balances",
	)
	defer buyerConnection.Close()
	expectReadyMessage(t, sellerConnection, "orders", "trades", "balances")
	expectReadyMessage(t, buyerConnection, "orders", "trades", "balances")

	response := performAuthenticatedRequestOnServer(t, server, ex, 1, http.MethodPost, "/order", `{
		"Type": "LIMIT",
		"Bid": false,
		"Size": 1,
		"Price": 100,
		"Market": "ETH"
	}`)
	if response.Code != http.StatusOK {
		t.Fatalf("place ask status: got %d body %s", response.Code, response.Body.String())
	}
	sellerOrder := readPrivateMessageUntil(t, sellerConnection, func(message privatedata.Message) bool {
		return message.Type == privatedata.MessageTypeOrder &&
			message.Order != nil &&
			message.Order.Side == "sell" &&
			message.Order.Status == "OPEN"
	})
	if sellerOrder.Order.Market != string(MarketETH) {
		t.Fatalf("unexpected seller order: %+v", sellerOrder.Order)
	}

	response = performAuthenticatedRequestOnServer(
		t,
		server,
		ex,
		buyer.ID,
		http.MethodPost,
		"/order",
		`{
			"Type": "LIMIT",
			"Bid": true,
			"Size": 1,
			"Price": 100,
			"Market": "ETH"
		}`,
	)
	if response.Code != http.StatusOK {
		t.Fatalf("place bid status: got %d body %s", response.Code, response.Body.String())
	}

	sellerTrade, sellerBalance := readTradeAndBalance(
		t,
		sellerConnection,
		"sell",
		"maker",
		assetUSDT,
	)
	buyerTrade, buyerBalance := readTradeAndBalance(
		t,
		buyerConnection,
		"buy",
		"taker",
		assetETH,
	)
	if sellerTrade.Side != "sell" || sellerTrade.LiquidityRole != "maker" {
		t.Fatalf("unexpected seller trade: %+v", sellerTrade)
	}
	if buyerTrade.Side != "buy" || buyerTrade.LiquidityRole != "taker" {
		t.Fatalf("unexpected buyer trade: %+v", buyerTrade)
	}
	if sellerTrade.TradeID == "" || sellerTrade.TradeID != buyerTrade.TradeID {
		t.Fatalf(
			"trade IDs differ: seller=%q buyer=%q",
			sellerTrade.TradeID,
			buyerTrade.TradeID,
		)
	}

	if sellerBalance.Currency != assetUSDT || buyerBalance.Currency != assetETH {
		t.Fatalf("unexpected balance updates: seller=%+v buyer=%+v", sellerBalance, buyerBalance)
	}
}

func TestPrivateWebSocketStreamsWithdrawalStatusAndBalance(t *testing.T) {
	ex := newPersistedTestExchange(t, "off")
	defer ex.Close()

	server := startHertzTestServer(t, func(h *server.Hertz) { ex.registerRoutes(h) })
	defer server.closeFn()

	connection := dialPrivateWebSocket(
		t,
		server.URL,
		issueTestBearerToken(t, ex, 1),
		"withdrawals,balances",
	)
	defer connection.Close()
	expectReadyMessage(t, connection, "balances", "withdrawals")

	response := postJSONWithToken(
		t,
		server.URL+"/users/1/withdrawals",
		issueTestBearerToken(t, ex, 1),
		`{"currency":"USDT","amount":"400","network":"MOCK","destination":"mock-wallet"}`,
		map[string]string{idempotencyHeader: "private-ws-withdrawal"},
	)
	if response.StatusCode != http.StatusAccepted {
		t.Fatalf("withdrawal status: got %d body %s", response.StatusCode, readResponseBody(t, response))
	}
	var fundingResponse fundingRequestResponse
	decodeHTTPResponse(t, response, &fundingResponse)

	withdrawal := readPrivateMessageUntil(t, connection, func(message privatedata.Message) bool {
		return message.Type == privatedata.MessageTypeWithdrawal &&
			message.Withdrawal != nil &&
			message.Withdrawal.Status == "COMPLETED"
	})
	if withdrawal.Withdrawal.RequestID != fundingResponse.ID {
		t.Fatalf(
			"withdrawal request ID = %q, want %q",
			withdrawal.Withdrawal.RequestID,
			fundingResponse.ID,
		)
	}
	readPrivateMessageUntil(t, connection, func(message privatedata.Message) bool {
		return message.Type == privatedata.MessageTypeBalance &&
			message.Balance != nil &&
			message.Balance.Currency == assetUSDT
	})
}

func TestPrivateWebSocketTopicPermissions(t *testing.T) {
	ex := newPersistedTestExchange(t, "off")
	defer ex.Close()
	trader := registerHTTPTestUser(t, ex, "ws_permissions", "ws-permissions@example.com")
	_, secret, err := ex.authService.CreateAPIKey(
		context.Background(),
		trader.ID,
		"account-only",
		[]auth.Permission{auth.PermissionAccountRead},
	)
	if err != nil {
		t.Fatal(err)
	}

	testServer := startHertzTestServer(t, func(h *server.Hertz) { ex.registerRoutes(h) })
	defer testServer.closeFn()
	req, err := http.NewRequest(http.MethodGet, testServer.URL+"/ws/private?topics=orders", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-API-Key", secret)
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusForbidden {
		body, _ := io.ReadAll(response.Body)
		t.Fatalf("status = %d, want 403; body %s", response.StatusCode, body)
	}
}

func dialPrivateWebSocket(t *testing.T, serverURL, token, topics string) *websocket.Conn {
	t.Helper()
	url := "ws" + strings.TrimPrefix(serverURL, "http") +
		"/ws/private?access_token=" + token + "&topics=" + topics
	connection, response, err := websocket.DefaultDialer.Dial(url, nil)
	if err != nil {
		body := ""
		if response != nil {
			body = readResponseBody(t, response)
		}
		t.Fatalf("dial private WebSocket: %v body=%s", err, body)
	}
	return connection
}

func expectReadyMessage(t *testing.T, connection *websocket.Conn, topics ...string) {
	t.Helper()
	message := readPrivateMessageUntil(t, connection, func(message privatedata.Message) bool {
		return message.Type == privatedata.MessageTypeReady
	})
	if message.Ready == nil {
		t.Fatal("ready payload is nil")
	}
	if len(message.Ready.Topics) != len(topics) {
		t.Fatalf("ready topics = %v, want %v", message.Ready.Topics, topics)
	}
	for index := range topics {
		if message.Ready.Topics[index] != topics[index] {
			t.Fatalf("ready topics = %v, want %v", message.Ready.Topics, topics)
		}
	}
}

func readPrivateMessageUntil(
	t *testing.T,
	connection *websocket.Conn,
	matches func(privatedata.Message) bool,
) privatedata.Message {
	t.Helper()
	_ = connection.SetReadDeadline(time.Now().Add(3 * time.Second))
	for {
		var message privatedata.Message
		if err := connection.ReadJSON(&message); err != nil {
			t.Fatalf("read private message: %v", err)
		}
		if matches(message) {
			return message
		}
	}
}

func readTradeAndBalance(
	t *testing.T,
	connection *websocket.Conn,
	side string,
	liquidityRole string,
	balanceCurrency string,
) (privatedata.TradeUpdate, privatedata.BalanceUpdate) {
	t.Helper()
	_ = connection.SetReadDeadline(time.Now().Add(5 * time.Second))
	var (
		trade   *privatedata.TradeUpdate
		balance *privatedata.BalanceUpdate
	)
	for trade == nil || balance == nil {
		var message privatedata.Message
		if err := connection.ReadJSON(&message); err != nil {
			t.Fatalf("read private message: %v", err)
		}
		switch {
		case message.Type == privatedata.MessageTypeTrade &&
			message.Trade != nil &&
			message.Trade.Side == side &&
			message.Trade.LiquidityRole == liquidityRole:
			update := *message.Trade
			trade = &update
		case message.Type == privatedata.MessageTypeBalance &&
			message.Balance != nil &&
			message.Balance.Currency == balanceCurrency:
			update := *message.Balance
			balance = &update
		}
	}
	return *trade, *balance
}

func postJSONWithToken(
	t *testing.T,
	target string,
	token string,
	body string,
	headers map[string]string,
) *http.Response {
	t.Helper()
	request, err := http.NewRequest(http.MethodPost, target, bytes.NewBufferString(body))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Authorization", "Bearer "+token)
	for name, value := range headers {
		request.Header.Set(name, value)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	return response
}

func readResponseBody(t *testing.T, response *http.Response) string {
	t.Helper()
	defer response.Body.Close()
	var buffer bytes.Buffer
	if _, err := buffer.ReadFrom(response.Body); err != nil {
		t.Fatal(err)
	}
	return buffer.String()
}

func decodeHTTPResponse(t *testing.T, response *http.Response, target any) {
	t.Helper()
	defer response.Body.Close()
	if err := json.NewDecoder(response.Body).Decode(target); err != nil {
		t.Fatal(err)
	}
}
