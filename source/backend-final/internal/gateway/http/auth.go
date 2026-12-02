package httpapi

import (
	"errors"
	"net/http"
	"strings"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/auth"
	userservice "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/user"
	"github.com/labstack/echo/v4"
	"github.com/sirupsen/logrus"
)

const principalContextKey = "auth.principal"

type loginRequest struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

type loginResponse struct {
	AccessToken string       `json:"accessToken"`
	TokenType   string       `json:"tokenType"`
	ExpiresAt   int64        `json:"expiresAt"`
	Permissions []string     `json:"permissions"`
	User        userResponse `json:"user"`
}

type createAPIKeyRequest struct {
	Name        string   `json:"name"`
	Permissions []string `json:"permissions"`
}

type apiKeyResponse struct {
	ID          string   `json:"id"`
	Name        string   `json:"name"`
	Permissions []string `json:"permissions"`
	CreatedAt   int64    `json:"createdAt"`
	RevokedAt   int64    `json:"revokedAt,omitempty"`
}

type createAPIKeyResponse struct {
	APIKey apiKeyResponse `json:"apiKey"`
	Secret string         `json:"secret"`
}

func (ex *Exchange) handleLogin(c echo.Context) error {
	var request loginRequest
	if err := c.Bind(&request); err != nil {
		return c.JSON(http.StatusBadRequest, APIError{Error: "invalid request body"})
	}

	result, err := ex.authService.Login(c.Request().Context(), request.Username, request.Password)
	if err != nil {
		return c.JSON(loginHTTPStatus(err), APIError{Error: err.Error()})
	}
	permissions := make([]string, len(result.Session.Permissions))
	for i, permission := range result.Session.Permissions {
		permissions[i] = string(permission)
	}
	return c.JSON(http.StatusOK, loginResponse{
		AccessToken: result.Session.AccessToken,
		TokenType:   result.Session.TokenType,
		ExpiresAt:   result.Session.ExpiresAt,
		Permissions: permissions,
		User:        newUserResponse(result.User),
	})
}

func (ex *Exchange) handleCreateAPIKey(c echo.Context) error {
	principal, err := requestPrincipal(c)
	if err != nil {
		return err
	}
	var request createAPIKeyRequest
	if err := c.Bind(&request); err != nil {
		return c.JSON(http.StatusBadRequest, APIError{Error: "invalid request body"})
	}
	permissions, err := auth.ParseAPIKeyPermissions(request.Permissions)
	if err != nil {
		return c.JSON(http.StatusBadRequest, APIError{Error: err.Error()})
	}

	key, secret, err := ex.authService.CreateAPIKey(
		c.Request().Context(),
		principal.UserID,
		request.Name,
		permissions,
	)
	if err != nil {
		return writeAPIKeyError(c, err)
	}
	return c.JSON(http.StatusCreated, createAPIKeyResponse{
		APIKey: newAPIKeyResponse(key),
		Secret: secret,
	})
}

func (ex *Exchange) handleListAPIKeys(c echo.Context) error {
	principal, err := requestPrincipal(c)
	if err != nil {
		return err
	}
	keys, err := ex.authService.ListAPIKeys(c.Request().Context(), principal.UserID)
	if err != nil {
		return writeAPIKeyError(c, err)
	}
	response := make([]apiKeyResponse, len(keys))
	for i, key := range keys {
		response[i] = newAPIKeyResponse(key)
	}
	return c.JSON(http.StatusOK, response)
}

func (ex *Exchange) handleRevokeAPIKey(c echo.Context) error {
	principal, err := requestPrincipal(c)
	if err != nil {
		return err
	}
	if err := ex.authService.RevokeAPIKey(
		c.Request().Context(),
		principal.UserID,
		c.Param("keyID"),
	); err != nil {
		return writeAPIKeyError(c, err)
	}
	return c.NoContent(http.StatusNoContent)
}

func (ex *Exchange) authorized(permission auth.Permission, next echo.HandlerFunc) echo.HandlerFunc {
	return ex.authorizedWithMethod("", permission, next)
}

func (ex *Exchange) sessionAuthorized(permission auth.Permission, next echo.HandlerFunc) echo.HandlerFunc {
	return ex.authorizedWithMethod(auth.AuthMethodSession, permission, next)
}

func (ex *Exchange) authorizedWithMethod(
	requiredMethod string,
	permission auth.Permission,
	next echo.HandlerFunc,
) echo.HandlerFunc {
	return func(c echo.Context) error {
		principal, err := ex.authenticate(c)
		if err != nil {
			return writeAuthenticationError(c, err)
		}
		if requiredMethod != "" && principal.Method != requiredMethod {
			return c.JSON(http.StatusForbidden, APIError{Error: "permission denied"})
		}
		if !principal.HasPermission(permission) {
			return c.JSON(http.StatusForbidden, APIError{Error: "permission denied"})
		}
		c.Set(principalContextKey, principal)
		return next(c)
	}
}

func (ex *Exchange) authenticate(c echo.Context) (auth.Principal, error) {
	if ex.authService == nil {
		return auth.Principal{}, errors.New("auth service unavailable")
	}
	if rawKey := strings.TrimSpace(c.Request().Header.Get("X-API-Key")); rawKey != "" {
		return ex.authService.AuthenticateAPIKey(c.Request().Context(), rawKey)
	}

	fields := strings.Fields(c.Request().Header.Get(echo.HeaderAuthorization))
	if len(fields) != 2 || !strings.EqualFold(fields[0], "Bearer") {
		return auth.Principal{}, auth.ErrInvalidCredential
	}
	return ex.authService.AuthenticateSession(c.Request().Context(), fields[1])
}

func requestPrincipal(c echo.Context) (auth.Principal, error) {
	principal, ok := c.Get(principalContextKey).(auth.Principal)
	if !ok || principal.UserID <= 0 {
		return auth.Principal{}, auth.ErrInvalidCredential
	}
	return principal, nil
}

func requireAuthenticatedUser(c echo.Context, userID int64) error {
	principal, err := requestPrincipal(c)
	if err != nil {
		return err
	}
	if principal.UserID != userID {
		return c.JSON(http.StatusForbidden, APIError{Error: "user does not match authenticated identity"})
	}
	return nil
}

func newAPIKeyResponse(key auth.APIKey) apiKeyResponse {
	permissions := make([]string, len(key.Permissions))
	for i, permission := range key.Permissions {
		permissions[i] = string(permission)
	}
	return apiKeyResponse{
		ID:          key.ID,
		Name:        key.Name,
		Permissions: permissions,
		CreatedAt:   key.CreatedAt,
		RevokedAt:   key.RevokedAt,
	}
}

func writeAuthenticationError(c echo.Context, err error) error {
	switch {
	case errors.Is(err, userservice.ErrUserFrozen):
		return c.JSON(http.StatusForbidden, APIError{Error: "user account is frozen"})
	case errors.Is(err, auth.ErrInvalidCredential), errors.Is(err, userservice.ErrNotFound):
		return c.JSON(http.StatusUnauthorized, APIError{Error: "unauthorized"})
	default:
		logrus.WithError(err).Error("authentication backend failed")
		return c.JSON(http.StatusServiceUnavailable, APIError{Error: "authentication unavailable"})
	}
}

func writeAPIKeyError(c echo.Context, err error) error {
	switch {
	case errors.Is(err, userservice.ErrUserFrozen):
		return c.JSON(http.StatusForbidden, APIError{Error: "user account is frozen"})
	case errors.Is(err, auth.ErrAPIKeyNotFound):
		return c.JSON(http.StatusNotFound, APIError{Error: err.Error()})
	case errors.Is(err, auth.ErrInvalidPermission), errors.Is(err, auth.ErrInvalidAPIKeyName):
		return c.JSON(http.StatusBadRequest, APIError{Error: err.Error()})
	case errors.Is(err, auth.ErrInvalidCredential):
		return c.JSON(http.StatusUnauthorized, APIError{Error: "unauthorized"})
	default:
		logrus.WithError(err).Error("api key backend failed")
		return c.JSON(http.StatusInternalServerError, APIError{Error: "api key operation failed"})
	}
}

func loginHTTPStatus(err error) int {
	switch {
	case errors.Is(err, userservice.ErrUserFrozen):
		return http.StatusForbidden
	case errors.Is(err, userservice.ErrInvalidCredentials):
		return http.StatusUnauthorized
	default:
		return http.StatusInternalServerError
	}
}
