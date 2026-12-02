package httpapi

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/custody"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/funding"
	userservice "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/user"
	"github.com/labstack/echo/v4"
)

func TestUserAndAccountHTTPFlow(t *testing.T) {
	ex := newUserAccountTestExchange()
	e := echo.New()
	e.POST("/users", ex.handleCreateUser)
	e.GET("/users/:userID", ex.handleGetUser)
	e.GET("/users/:userID/accounts", ex.handleGetUserAccounts)
	e.POST("/users/:userID/accounts/:currency/deposit", ex.handleDeposit)

	response := performRequest(e, http.MethodPost, "/users", `{
		"username": "Trader_01",
		"email": "trader@example.com",
		"password": "correct-horse"
	}`)
	if response.Code != http.StatusCreated {
		t.Fatalf("create user status: got %d body %s", response.Code, response.Body.String())
	}
	if strings.Contains(response.Body.String(), "correct-horse") || strings.Contains(response.Body.String(), "PasswordHash") {
		t.Fatal("create user response leaked password data")
	}

	var created userResponse
	decodeResponse(t, response, &created)
	if created.ID <= 0 || created.Username != "trader_01" || created.Status != "ACTIVE" {
		t.Fatalf("unexpected created user: %+v", created)
	}

	response = performRequest(e, http.MethodGet, "/users/1", "")
	if response.Code != http.StatusOK {
		t.Fatalf("get user status: got %d body %s", response.Code, response.Body.String())
	}

	response = performRequest(e, http.MethodPost, "/users/1/accounts/usdt/deposit", `{"amount":"1000"}`)
	if response.Code != http.StatusOK {
		t.Fatalf("deposit status: got %d body %s", response.Code, response.Body.String())
	}
	var balance balanceResponse
	decodeResponse(t, response, &balance)
	if balance.Currency != "USDT" || balance.Available != "1000" || balance.Frozen != "0" {
		t.Fatalf("unexpected balance: %+v", balance)
	}

	response = performRequest(e, http.MethodGet, "/users/1/accounts", "")
	if response.Code != http.StatusOK {
		t.Fatalf("list accounts status: got %d body %s", response.Code, response.Body.String())
	}
	var balances []balanceResponse
	decodeResponse(t, response, &balances)
	if len(balances) != 1 || balances[0].Currency != "USDT" {
		t.Fatalf("unexpected accounts: %+v", balances)
	}

	response = performRequest(e, http.MethodPost, "/users", `{
		"username": "trader_01",
		"email": "other@example.com",
		"password": "correct-horse"
	}`)
	if response.Code != http.StatusConflict {
		t.Fatalf("duplicate user status: got %d body %s", response.Code, response.Body.String())
	}
}

func TestDepositRejectsInvalidAmount(t *testing.T) {
	ex := newUserAccountTestExchange()
	e := echo.New()
	e.POST("/users", ex.handleCreateUser)
	e.POST("/users/:userID/accounts/:currency/deposit", ex.handleDeposit)

	response := performRequest(e, http.MethodPost, "/users", `{
		"username": "trader",
		"email": "trader@example.com",
		"password": "correct-horse"
	}`)
	if response.Code != http.StatusCreated {
		t.Fatalf("create user status: got %d body %s", response.Code, response.Body.String())
	}

	response = performRequest(e, http.MethodPost, "/users/1/accounts/usdt/deposit", `{"amount":"0"}`)
	if response.Code != http.StatusBadRequest {
		t.Fatalf("invalid deposit status: got %d body %s", response.Code, response.Body.String())
	}
}

func newUserAccountTestExchange() *Exchange {
	accounts := account.NewService()
	fundingService, err := funding.NewService(
		funding.NewMemoryStore(),
		accounts,
		custody.NewMock(),
	)
	if err != nil {
		panic(err)
	}
	return &Exchange{
		users:    userservice.NewService(userservice.NewMemoryStore()),
		accounts: accounts,
		funding:  fundingService,
	}
}

func performRequest(e *echo.Echo, method, target, body string) *httptest.ResponseRecorder {
	return performRequestWithHeaders(e, method, target, body, nil)
}

func performRequestWithHeaders(
	e *echo.Echo,
	method string,
	target string,
	body string,
	headers map[string]string,
) *httptest.ResponseRecorder {
	var requestBody *bytes.Reader
	if body == "" {
		requestBody = bytes.NewReader(nil)
	} else {
		requestBody = bytes.NewReader([]byte(body))
	}
	request := httptest.NewRequest(method, target, requestBody)
	request.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	for key, value := range headers {
		request.Header.Set(key, value)
	}
	response := httptest.NewRecorder()
	e.ServeHTTP(response, request)
	return response
}

func decodeResponse(t *testing.T, response *httptest.ResponseRecorder, target any) {
	t.Helper()
	if err := json.NewDecoder(response.Body).Decode(target); err != nil {
		t.Fatalf("decode response: %v", err)
	}
}
