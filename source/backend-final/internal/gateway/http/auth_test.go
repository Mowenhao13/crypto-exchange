package httpapi

import (
	"context"
	"net/http"
	"strconv"
	"strings"
	"testing"

	userservice "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/user"
	"github.com/labstack/echo/v4"
)

func TestAPIKeyHTTPLifecycleAndPermissionEnforcement(t *testing.T) {
	ex := newUserAccountTestExchange(t)
	e := echo.New()
	ex.registerRoutes(e)
	trader := registerHTTPTestUser(t, ex, "api_trader", "api-trader@example.com")
	login := loginHTTPTestUser(t, e, "api_trader", "correct-horse")

	response := performRequestWithHeaders(e, http.MethodPost, "/api-keys", `{
		"name": "account-reader",
		"permissions": ["account:read"]
	}`, map[string]string{
		echo.HeaderAuthorization: "Bearer " + login.AccessToken,
	})
	if response.Code != http.StatusCreated {
		t.Fatalf("create api key status: got %d body %s", response.Code, response.Body.String())
	}
	var created createAPIKeyResponse
	decodeResponse(t, response, &created)
	if created.Secret == "" || created.APIKey.ID == "" {
		t.Fatalf("unexpected api key response: %+v", created)
	}
	if !strings.Contains(created.Secret, created.APIKey.ID+".") {
		t.Fatalf("api key secret has unexpected format: %q", created.Secret)
	}
	if len(created.APIKey.Permissions) != 1 ||
		created.APIKey.Permissions[0] != "account:read" {
		t.Fatalf("unexpected permissions: %+v", created.APIKey.Permissions)
	}

	response = performRequestWithHeaders(e, http.MethodGet, "/users/1", "", map[string]string{
		"X-API-Key": created.Secret,
	})
	if response.Code != http.StatusOK {
		t.Fatalf("api key read status: got %d body %s", response.Code, response.Body.String())
	}

	response = performRequestWithHeaders(
		e,
		http.MethodPost,
		"/users/1/accounts/usdt/deposit",
		`{"amount":"100"}`,
		map[string]string{"X-API-Key": created.Secret},
	)
	if response.Code != http.StatusForbidden {
		t.Fatalf("api key deposit status: got %d body %s", response.Code, response.Body.String())
	}

	response = performRequestWithHeaders(e, http.MethodPost, "/api-keys", `{
		"name": "forbidden-child",
		"permissions": ["account:read"]
	}`, map[string]string{"X-API-Key": created.Secret})
	if response.Code != http.StatusForbidden {
		t.Fatalf("api key management status: got %d body %s", response.Code, response.Body.String())
	}

	response = performRequestWithHeaders(e, http.MethodGet, "/api-keys", "", map[string]string{
		echo.HeaderAuthorization: "Bearer " + login.AccessToken,
	})
	if response.Code != http.StatusOK {
		t.Fatalf("list api keys status: got %d body %s", response.Code, response.Body.String())
	}
	if strings.Contains(response.Body.String(), created.Secret) ||
		strings.Contains(response.Body.String(), "secretHash") {
		t.Fatal("api key listing leaked secret material")
	}
	var listed []apiKeyResponse
	decodeResponse(t, response, &listed)
	if len(listed) != 1 || listed[0].ID != created.APIKey.ID {
		t.Fatalf("unexpected api key list: %+v", listed)
	}

	response = performRequestWithHeaders(
		e,
		http.MethodDelete,
		"/api-keys/"+created.APIKey.ID,
		"",
		map[string]string{echo.HeaderAuthorization: "Bearer " + login.AccessToken},
	)
	if response.Code != http.StatusNoContent {
		t.Fatalf("revoke api key status: got %d body %s", response.Code, response.Body.String())
	}
	response = performRequestWithHeaders(e, http.MethodGet, "/users/"+itoa(trader.ID), "", map[string]string{
		"X-API-Key": created.Secret,
	})
	if response.Code != http.StatusUnauthorized {
		t.Fatalf("revoked api key status: got %d body %s", response.Code, response.Body.String())
	}
}

func TestFrozenUserInterceptionBlocksExistingSessionAndAPIKey(t *testing.T) {
	ex := newUserAccountTestExchange(t)
	e := echo.New()
	ex.registerRoutes(e)
	trader := registerHTTPTestUser(t, ex, "frozen_trader", "frozen-trader@example.com")
	login := loginHTTPTestUser(t, e, "frozen_trader", "correct-horse")

	response := performRequestWithHeaders(e, http.MethodPost, "/api-keys", `{
		"name": "reader",
		"permissions": ["account:read"]
	}`, map[string]string{
		echo.HeaderAuthorization: "Bearer " + login.AccessToken,
	})
	if response.Code != http.StatusCreated {
		t.Fatalf("create api key status: got %d body %s", response.Code, response.Body.String())
	}
	var created createAPIKeyResponse
	decodeResponse(t, response, &created)

	if err := ex.users.SetStatus(context.Background(), trader.ID, userservice.StatusFrozen); err != nil {
		t.Fatal(err)
	}

	for name, headers := range map[string]map[string]string{
		"session": {echo.HeaderAuthorization: "Bearer " + login.AccessToken},
		"api key": {"X-API-Key": created.Secret},
	} {
		t.Run(name, func(t *testing.T) {
			response := performRequestWithHeaders(
				e,
				http.MethodGet,
				"/users/"+itoa(trader.ID),
				"",
				headers,
			)
			if response.Code != http.StatusForbidden {
				t.Fatalf("frozen request status: got %d body %s", response.Code, response.Body.String())
			}
		})
	}

	response = performRequest(e, http.MethodPost, "/auth/login", `{
		"username": "frozen_trader",
		"password": "correct-horse"
	}`)
	if response.Code != http.StatusForbidden {
		t.Fatalf("frozen login status: got %d body %s", response.Code, response.Body.String())
	}
}

func TestAuthenticatedUserCannotReadAnotherUsersProfile(t *testing.T) {
	ex := newUserAccountTestExchange(t)
	e := echo.New()
	ex.registerRoutes(e)
	first := registerHTTPTestUser(t, ex, "first_trader", "first@example.com")
	second := registerHTTPTestUser(t, ex, "second_trader", "second@example.com")
	login := loginHTTPTestUser(t, e, "first_trader", "correct-horse")

	response := performRequestWithHeaders(
		e,
		http.MethodGet,
		"/users/"+itoa(second.ID),
		"",
		map[string]string{echo.HeaderAuthorization: "Bearer " + login.AccessToken},
	)
	if response.Code != http.StatusForbidden {
		t.Fatalf("cross-user read status: got %d body %s", response.Code, response.Body.String())
	}

	response = performRequestWithHeaders(
		e,
		http.MethodGet,
		"/users/"+itoa(first.ID),
		"",
		map[string]string{echo.HeaderAuthorization: "Bearer " + login.AccessToken},
	)
	if response.Code != http.StatusOK {
		t.Fatalf("own profile status: got %d body %s", response.Code, response.Body.String())
	}
}

func registerHTTPTestUser(t *testing.T, ex *Exchange, username, email string) userservice.User {
	t.Helper()
	u, err := ex.users.Register(context.Background(), userservice.CreateInput{
		Username: username,
		Email:    email,
		Password: "correct-horse",
	})
	if err != nil {
		t.Fatal(err)
	}
	return u
}

func loginHTTPTestUser(t *testing.T, e *echo.Echo, username, password string) loginResponse {
	t.Helper()
	response := performRequest(e, http.MethodPost, "/auth/login", `{
		"username": "`+username+`",
		"password": "`+password+`"
	}`)
	if response.Code != http.StatusOK {
		t.Fatalf("login status: got %d body %s", response.Code, response.Body.String())
	}
	var login loginResponse
	decodeResponse(t, response, &login)
	return login
}

func itoa(value int64) string {
	return strconv.FormatInt(value, 10)
}
