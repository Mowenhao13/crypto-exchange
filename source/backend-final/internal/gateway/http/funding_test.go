package httpapi

import (
	"context"
	"net/http"
	"testing"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/auth"
	"github.com/labstack/echo/v4"
)

func TestDepositAndWithdrawalFundingStateMachineHTTPFlow(t *testing.T) {
	ex := newUserAccountTestExchange(t)
	e := echo.New()
	e.POST("/users", EchoAdapter{}.Wrap(ex.handleCreateUser))
	e.GET("/users/:userID/accounts", EchoAdapter{}.Wrap(ex.authorized(auth.PermissionAccountRead, ex.handleGetUserAccounts)))
	e.POST("/users/:userID/deposits", EchoAdapter{}.Wrap(ex.authorized(auth.PermissionAccountDeposit, ex.handleInitiateDeposit)))
	e.POST(
		"/users/:userID/withdrawals",
		EchoAdapter{}.Wrap(ex.authorized(auth.PermissionAccountWithdraw, ex.handleInitiateWithdrawal)),
	)
	e.GET("/users/:userID/funding", EchoAdapter{}.Wrap(ex.authorized(auth.PermissionAccountRead, ex.handleListFundingRequests)))
	e.GET(
		"/users/:userID/funding/:requestID",
		EchoAdapter{}.Wrap(ex.authorized(auth.PermissionAccountRead, ex.handleGetFundingRequest)),
	)

	response := performRequest(e, http.MethodPost, "/users", `{
		"username": "funding_trader",
		"email": "funding-trader@example.com",
		"password": "correct-horse"
	}`)
	if response.Code != http.StatusCreated {
		t.Fatalf("create user status: got %d body %s", response.Code, response.Body.String())
	}

	depositHeaders := map[string]string{idempotencyHeader: "deposit-1"}
	response = performAuthenticatedRequestWithHeaders(
		t,
		e,
		ex,
		1,
		http.MethodPost,
		"/users/1/deposits",
		`{"currency":"USDT","amount":"1000","network":"MOCK"}`,
		depositHeaders,
	)
	if response.Code != http.StatusAccepted {
		t.Fatalf("deposit status: got %d body %s", response.Code, response.Body.String())
	}
	var deposit fundingRequestResponse
	decodeResponse(t, response, &deposit)
	if deposit.Status != "COMPLETED" || deposit.Kind != "DEPOSIT" || deposit.Amount != "1000" {
		t.Fatalf("unexpected deposit response: %+v", deposit)
	}

	response = performAuthenticatedRequestWithHeaders(
		t,
		e,
		ex,
		1,
		http.MethodPost,
		"/users/1/deposits",
		`{"currency":"USDT","amount":"1000","network":"MOCK"}`,
		depositHeaders,
	)
	if response.Code != http.StatusAccepted {
		t.Fatalf("idempotent deposit status: got %d body %s", response.Code, response.Body.String())
	}
	var repeatedDeposit fundingRequestResponse
	decodeResponse(t, response, &repeatedDeposit)
	if repeatedDeposit.ID != deposit.ID {
		t.Fatalf("idempotent deposit changed request id: %s != %s", repeatedDeposit.ID, deposit.ID)
	}

	withdrawalHeaders := map[string]string{idempotencyHeader: "withdrawal-1"}
	response = performAuthenticatedRequestWithHeaders(
		t,
		e,
		ex,
		1,
		http.MethodPost,
		"/users/1/withdrawals",
		`{"currency":"USDT","amount":"400","network":"MOCK","destination":"mock-wallet-1"}`,
		withdrawalHeaders,
	)
	if response.Code != http.StatusAccepted {
		t.Fatalf("withdrawal status: got %d body %s", response.Code, response.Body.String())
	}
	var withdrawal fundingRequestResponse
	decodeResponse(t, response, &withdrawal)
	if withdrawal.Status != "COMPLETED" || withdrawal.Kind != "WITHDRAWAL" || withdrawal.Amount != "400" {
		t.Fatalf("unexpected withdrawal response: %+v", withdrawal)
	}

	response = performAuthenticatedRequestWithHeaders(
		t,
		e,
		ex,
		1,
		http.MethodPost,
		"/users/1/withdrawals",
		`{"currency":"USDT","amount":"400","network":"MOCK","destination":"mock-wallet-1"}`,
		withdrawalHeaders,
	)
	if response.Code != http.StatusAccepted {
		t.Fatalf("idempotent withdrawal status: got %d body %s", response.Code, response.Body.String())
	}
	var repeatedWithdrawal fundingRequestResponse
	decodeResponse(t, response, &repeatedWithdrawal)
	if repeatedWithdrawal.ID != withdrawal.ID {
		t.Fatalf(
			"idempotent withdrawal changed request id: %s != %s",
			repeatedWithdrawal.ID,
			withdrawal.ID,
		)
	}

	response = performAuthenticatedRequest(t, e, ex, 1, http.MethodGet, "/users/1/accounts", "")
	if response.Code != http.StatusOK {
		t.Fatalf("accounts status: got %d body %s", response.Code, response.Body.String())
	}
	var balances []balanceResponse
	decodeResponse(t, response, &balances)
	if len(balances) != 1 || balances[0].Available != "600" || balances[0].Frozen != "0" {
		t.Fatalf("unexpected balances after funding flow: %+v", balances)
	}

	response = performAuthenticatedRequest(t, e, ex, 1, http.MethodGet, "/users/1/funding", "")
	if response.Code != http.StatusOK {
		t.Fatalf("list funding status: got %d body %s", response.Code, response.Body.String())
	}
	var requests []fundingRequestResponse
	decodeResponse(t, response, &requests)
	if len(requests) != 2 {
		t.Fatalf("funding request count: got %d want 2", len(requests))
	}

	response = performAuthenticatedRequest(
		t,
		e,
		ex,
		1,
		http.MethodGet,
		"/users/1/funding/"+withdrawal.ID,
		"",
	)
	if response.Code != http.StatusOK {
		t.Fatalf("get funding status: got %d body %s", response.Code, response.Body.String())
	}
}

func TestWithdrawalRejectsInsufficientFunds(t *testing.T) {
	ex := newUserAccountTestExchange(t)
	e := echo.New()
	e.POST("/users", EchoAdapter{}.Wrap(ex.handleCreateUser))
	e.POST("/users/:userID/deposits", EchoAdapter{}.Wrap(ex.authorized(auth.PermissionAccountDeposit, ex.handleInitiateDeposit)))
	e.POST(
		"/users/:userID/withdrawals",
		EchoAdapter{}.Wrap(ex.authorized(auth.PermissionAccountWithdraw, ex.handleInitiateWithdrawal)),
	)

	response := performRequest(e, http.MethodPost, "/users", `{
		"username": "small_trader",
		"email": "small-trader@example.com",
		"password": "correct-horse"
	}`)
	if response.Code != http.StatusCreated {
		t.Fatalf("create user status: got %d body %s", response.Code, response.Body.String())
	}
	response = performAuthenticatedRequestWithHeaders(
		t,
		e,
		ex,
		1,
		http.MethodPost,
		"/users/1/deposits",
		`{"currency":"USDT","amount":"100"}`,
		map[string]string{idempotencyHeader: "deposit-small"},
	)
	if response.Code != http.StatusAccepted {
		t.Fatalf("deposit status: got %d body %s", response.Code, response.Body.String())
	}

	response = performAuthenticatedRequestWithHeaders(
		t,
		e,
		ex,
		1,
		http.MethodPost,
		"/users/1/withdrawals",
		`{"currency":"USDT","amount":"101","destination":"mock-wallet-1"}`,
		map[string]string{idempotencyHeader: "withdrawal-too-large"},
	)
	if response.Code != http.StatusConflict {
		t.Fatalf("insufficient withdrawal status: got %d body %s", response.Code, response.Body.String())
	}
}

func TestFundingInitiationRequiresIdempotencyKey(t *testing.T) {
	ex := newUserAccountTestExchange(t)
	e := echo.New()
	e.POST("/users", EchoAdapter{}.Wrap(ex.handleCreateUser))
	e.POST("/users/:userID/deposits", EchoAdapter{}.Wrap(ex.authorized(auth.PermissionAccountDeposit, ex.handleInitiateDeposit)))
	e.POST(
		"/users/:userID/withdrawals",
		EchoAdapter{}.Wrap(ex.authorized(auth.PermissionAccountWithdraw, ex.handleInitiateWithdrawal)),
	)

	response := performRequest(e, http.MethodPost, "/users", `{
		"username": "idempotent_trader",
		"email": "idempotent-trader@example.com",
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
		"/users/1/deposits",
		`{"currency":"USDT","amount":"100"}`,
	)
	if response.Code != http.StatusBadRequest {
		t.Fatalf("deposit without idempotency key status: got %d body %s", response.Code, response.Body.String())
	}

	response = performAuthenticatedRequest(
		t,
		e,
		ex,
		1,
		http.MethodPost,
		"/users/1/withdrawals",
		`{"currency":"USDT","amount":"100","destination":"mock-wallet-1"}`,
	)
	if response.Code != http.StatusBadRequest {
		t.Fatalf("withdrawal without idempotency key status: got %d body %s", response.Code, response.Body.String())
	}
}

func TestFundingRoutesRequireAuthenticationAndOwnership(t *testing.T) {
	ex := newUserAccountTestExchange(t)
	e := echo.New()
	ex.registerRoutes(e)
	first := registerHTTPTestUser(t, ex, "funding_owner", "funding-owner@example.com")
	second := registerHTTPTestUser(t, ex, "funding_other", "funding-other@example.com")

	response := performRequest(e, http.MethodPost, "/users/1/deposits", `{
		"currency": "USDT",
		"amount": "100"
	}`)
	if response.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated funding status: got %d body %s", response.Code, response.Body.String())
	}

	key, secret, err := ex.authService.CreateAPIKey(
		context.Background(),
		first.ID,
		"read-only",
		[]auth.Permission{auth.PermissionAccountRead},
	)
	if err != nil {
		t.Fatal(err)
	}
	if key.ID == "" {
		t.Fatal("api key was not created")
	}
	response = performRequestWithHeaders(
		e,
		http.MethodPost,
		"/users/"+itoa(first.ID)+"/withdrawals",
		`{"currency":"USDT","amount":"100","destination":"mock-wallet"}`,
		map[string]string{
			"X-API-Key":       secret,
			idempotencyHeader: "withdraw-permission-check",
		},
	)
	if response.Code != http.StatusForbidden {
		t.Fatalf("withdraw permission status: got %d body %s", response.Code, response.Body.String())
	}

	response = performAuthenticatedRequest(
		t,
		e,
		ex,
		first.ID,
		http.MethodGet,
		"/users/"+itoa(second.ID)+"/funding",
		"",
	)
	if response.Code != http.StatusForbidden {
		t.Fatalf("cross-user funding status: got %d body %s", response.Code, response.Body.String())
	}
}
