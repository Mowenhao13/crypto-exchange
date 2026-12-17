package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/auth"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/custody"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/funding"
	userservice "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/user"
	"github.com/labstack/echo/v4"
)

func TestUserAndAccountHTTPFlow(t *testing.T) {
	ex := newUserAccountTestExchange(t)
	e := echo.New()
	e.POST("/users", EchoAdapter{}.Wrap(ex.handleCreateUser))
	e.POST("/auth/login", EchoAdapter{}.Wrap(ex.handleLogin))
	e.GET("/users/:userID", EchoAdapter{}.Wrap(ex.authorized(auth.PermissionAccountRead, ex.handleGetUser)))
	e.GET(
		"/users/:userID/accounts",
		EchoAdapter{}.Wrap(ex.authorized(auth.PermissionAccountRead, ex.handleGetUserAccounts)),
	)
	e.POST(
		"/users/:userID/accounts/:currency/deposit",
		EchoAdapter{}.Wrap(ex.authorized(auth.PermissionAccountDeposit, ex.handleDeposit)),
	)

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

	response = performRequest(e, http.MethodPost, "/auth/login", `{
		"username": "trader_01",
		"password": "correct-horse"
	}`)
	if response.Code != http.StatusOK {
		t.Fatalf("login status: got %d body %s", response.Code, response.Body.String())
	}
	var login loginResponse
	decodeResponse(t, response, &login)
	if login.AccessToken == "" || login.TokenType != "Bearer" || login.User.ID != created.ID {
		t.Fatalf("unexpected login response: %+v", login)
	}
	bearerToken := login.AccessToken

	response = performRequest(e, http.MethodGet, "/users/1", "")
	if response.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated user status: got %d body %s", response.Code, response.Body.String())
	}

	response = performRequestWithHeaders(e, http.MethodGet, "/users/1", "", map[string]string{
		echo.HeaderAuthorization: "Bearer " + bearerToken,
	})
	if response.Code != http.StatusOK {
		t.Fatalf("get user status: got %d body %s", response.Code, response.Body.String())
	}

	response = performRequestWithHeaders(
		e,
		http.MethodPost,
		"/users/1/accounts/usdt/deposit",
		`{"amount":"1000"}`,
		map[string]string{echo.HeaderAuthorization: "Bearer " + bearerToken},
	)
	if response.Code != http.StatusOK {
		t.Fatalf("deposit status: got %d body %s", response.Code, response.Body.String())
	}
	var balance balanceResponse
	decodeResponse(t, response, &balance)
	if balance.Currency != "USDT" || balance.Available != "1000" || balance.Frozen != "0" {
		t.Fatalf("unexpected balance: %+v", balance)
	}

	response = performRequestWithHeaders(e, http.MethodGet, "/users/1/accounts", "", map[string]string{
		echo.HeaderAuthorization: "Bearer " + bearerToken,
	})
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
	ex := newUserAccountTestExchange(t)
	e := echo.New()
	e.POST("/users", EchoAdapter{}.Wrap(ex.handleCreateUser))
	e.POST(
		"/users/:userID/accounts/:currency/deposit",
		EchoAdapter{}.Wrap(ex.authorized(auth.PermissionAccountDeposit, ex.handleDeposit)),
	)

	response := performRequest(e, http.MethodPost, "/users", `{
		"username": "trader",
		"email": "trader@example.com",
		"password": "correct-horse"
	}`)
	if response.Code != http.StatusCreated {
		t.Fatalf("create user status: got %d body %s", response.Code, response.Body.String())
	}

	response = performAuthenticatedRequest(
		t,
		e,
		ex,
		1,
		http.MethodPost,
		"/users/1/accounts/usdt/deposit",
		`{"amount":"0"}`,
	)
	if response.Code != http.StatusBadRequest {
		t.Fatalf("invalid deposit status: got %d body %s", response.Code, response.Body.String())
	}
}

func newUserAccountTestExchange(t *testing.T) *Exchange {
	t.Helper()
	users := userservice.NewService(userservice.NewMemoryStore())
	accounts := account.NewService()
	fundingService, err := funding.NewService(
		funding.NewMemoryStore(),
		accounts,
		custody.NewMock(),
	)
	if err != nil {
		t.Fatal(err)
	}
	return &Exchange{
		users:       users,
		accounts:    accounts,
		authService: newHTTPTestAuthService(t, users),
		funding:     fundingService,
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
	for name, value := range headers {
		request.Header.Set(name, value)
	}
	response := httptest.NewRecorder()
	e.ServeHTTP(response, request)
	return response
}

func performAuthenticatedRequest(
	t *testing.T,
	e *echo.Echo,
	ex *Exchange,
	userID int64,
	method string,
	target string,
	body string,
) *httptest.ResponseRecorder {
	return performAuthenticatedRequestWithHeaders(t, e, ex, userID, method, target, body, nil)
}

func performAuthenticatedRequestWithHeaders(
	t *testing.T,
	e *echo.Echo,
	ex *Exchange,
	userID int64,
	method string,
	target string,
	body string,
	headers map[string]string,
) *httptest.ResponseRecorder {
	t.Helper()
	token := issueTestBearerToken(t, ex, userID)
	requestHeaders := make(map[string]string, len(headers)+1)
	for name, value := range headers {
		requestHeaders[name] = value
	}
	requestHeaders[echo.HeaderAuthorization] = "Bearer " + token
	return performRequestWithHeaders(e, method, target, body, requestHeaders)
}

func issueTestBearerToken(t *testing.T, ex *Exchange, userID int64) string {
	t.Helper()
	u, err := ex.users.Get(context.Background(), userID)
	if err != nil {
		t.Fatal(err)
	}
	session, err := ex.authService.IssueSession(context.Background(), u)
	if err != nil {
		t.Fatal(err)
	}
	return session.AccessToken
}

func newHTTPTestAuthService(t *testing.T, users *userservice.Service) *auth.Service {
	t.Helper()
	service, err := auth.NewService(users, auth.NewMemoryAPIKeyStore(), auth.Options{
		SigningKey: []byte("0123456789abcdef0123456789abcdef"),
	})
	if err != nil {
		t.Fatal(err)
	}
	return service
}

func decodeResponse(t *testing.T, response *httptest.ResponseRecorder, target any) {
	t.Helper()
	if err := json.NewDecoder(response.Body).Decode(target); err != nil {
		t.Fatalf("decode response: %v", err)
	}
}
