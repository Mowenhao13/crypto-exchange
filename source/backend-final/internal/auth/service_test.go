package auth

import (
	"context"
	"crypto/sha256"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/user"
	"github.com/golang-jwt/jwt"
)

func TestLoginIssuesSessionAndRejectsFrozenUser(t *testing.T) {
	ctx := context.Background()
	users := user.NewService(user.NewMemoryStore())
	trader, err := users.Register(ctx, user.CreateInput{
		Username: "trader",
		Email:    "trader@example.com",
		Password: "correct-horse",
	})
	if err != nil {
		t.Fatal(err)
	}
	service := newTestService(t, users)

	result, err := service.Login(ctx, "TRADER", "correct-horse")
	if err != nil {
		t.Fatal(err)
	}
	if result.Session.AccessToken == "" || result.Session.TokenType != "Bearer" {
		t.Fatalf("unexpected session: %+v", result.Session)
	}
	if result.Session.ExpiresAt <= time.Now().UnixMilli() {
		t.Fatalf("session already expired: %d", result.Session.ExpiresAt)
	}

	principal, err := service.AuthenticateSession(ctx, result.Session.AccessToken)
	if err != nil {
		t.Fatal(err)
	}
	if principal.UserID != trader.ID || principal.Method != AuthMethodSession {
		t.Fatalf("unexpected principal: %+v", principal)
	}
	if !principal.HasPermission(PermissionOrderWrite) ||
		!principal.HasPermission(PermissionAPIKeyManage) {
		t.Fatalf("session permissions: %+v", principal.Permissions)
	}
	tamperedBytes := []byte(result.Session.AccessToken)
	if tamperedBytes[0] == 'a' {
		tamperedBytes[0] = 'b'
	} else {
		tamperedBytes[0] = 'a'
	}
	tampered := string(tamperedBytes)
	if _, err := service.AuthenticateSession(ctx, tampered); !errors.Is(err, ErrInvalidCredential) {
		t.Fatalf("tampered session error = %v", err)
	}

	if err := users.SetStatus(ctx, trader.ID, user.StatusFrozen); err != nil {
		t.Fatal(err)
	}
	if _, err := service.AuthenticateSession(ctx, result.Session.AccessToken); !errors.Is(err, user.ErrUserFrozen) {
		t.Fatalf("frozen session error = %v", err)
	}
	if _, err := service.Login(ctx, "trader", "correct-horse"); !errors.Is(err, user.ErrUserFrozen) {
		t.Fatalf("frozen login error = %v", err)
	}
}

func TestOptionsFromEnv(t *testing.T) {
	t.Setenv("AUTH_SIGNING_KEY", "")
	if _, err := OptionsFromEnv(); err == nil {
		t.Fatal("expected missing signing key error")
	}

	t.Setenv("AUTH_SIGNING_KEY", "0123456789abcdef0123456789abcdef")
	t.Setenv("AUTH_TOKEN_TTL", "30m")
	options, err := OptionsFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if string(options.SigningKey) != "0123456789abcdef0123456789abcdef" ||
		options.SessionTTL != 30*time.Minute {
		t.Fatalf("unexpected options: %+v", options)
	}
}

func TestAuthenticateSessionRejectsExpiredAndNonHS256Tokens(t *testing.T) {
	ctx := context.Background()
	users := user.NewService(user.NewMemoryStore())
	trader, err := users.Register(ctx, user.CreateInput{
		Username: "token_trader",
		Email:    "token-trader@example.com",
		Password: "correct-horse",
	})
	if err != nil {
		t.Fatal(err)
	}
	service := newTestService(t, users)
	permissions := SessionPermissions()

	expiredClaims := sessionClaims{
		UserID:      trader.ID,
		Permissions: permissions,
		StandardClaims: jwt.StandardClaims{
			Issuer:    service.issuer,
			Subject:   strconv.FormatInt(trader.ID, 10),
			ExpiresAt: time.Now().Add(-time.Minute).Unix(),
		},
	}
	expired, err := jwt.NewWithClaims(jwt.SigningMethodHS256, expiredClaims).SignedString(service.signingKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.AuthenticateSession(ctx, expired); !errors.Is(err, ErrInvalidCredential) {
		t.Fatalf("expired token error = %v", err)
	}

	wrongAlgorithmClaims := sessionClaims{
		UserID:      trader.ID,
		Permissions: permissions,
		StandardClaims: jwt.StandardClaims{
			Issuer:    service.issuer,
			Subject:   strconv.FormatInt(trader.ID, 10),
			ExpiresAt: time.Now().Add(time.Minute).Unix(),
		},
	}
	wrongAlgorithm, err := jwt.NewWithClaims(
		jwt.SigningMethodHS512,
		wrongAlgorithmClaims,
	).SignedString(service.signingKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.AuthenticateSession(ctx, wrongAlgorithm); !errors.Is(err, ErrInvalidCredential) {
		t.Fatalf("wrong algorithm error = %v", err)
	}
}

func TestAPIKeyLifecycleAndPermissions(t *testing.T) {
	ctx := context.Background()
	users := user.NewService(user.NewMemoryStore())
	trader, err := users.Register(ctx, user.CreateInput{
		Username: "api_trader",
		Email:    "api-trader@example.com",
		Password: "correct-horse",
	})
	if err != nil {
		t.Fatal(err)
	}
	service := newTestService(t, users)

	key, secret, err := service.CreateAPIKey(
		ctx,
		trader.ID,
		"  read-only  ",
		[]Permission{PermissionAccountRead, PermissionAccountRead},
	)
	if err != nil {
		t.Fatal(err)
	}
	if key.ID == "" || secret == "" {
		t.Fatal("api key credentials were not issued")
	}
	if key.Name != "read-only" {
		t.Fatalf("api key name = %q", key.Name)
	}
	if len(key.Permissions) != 1 || key.Permissions[0] != PermissionAccountRead {
		t.Fatalf("unexpected permissions: %+v", key.Permissions)
	}
	if rawHash := sha256String(secret); rawHash == string(key.SecretHash[:]) {
		t.Fatal("secret hash unexpectedly equals the secret")
	}

	principal, err := service.AuthenticateAPIKey(ctx, secret)
	if err != nil {
		t.Fatal(err)
	}
	if principal.UserID != trader.ID || principal.Method != AuthMethodAPIKey {
		t.Fatalf("unexpected principal: %+v", principal)
	}
	if !principal.HasPermission(PermissionAccountRead) ||
		principal.HasPermission(PermissionOrderWrite) {
		t.Fatalf("unexpected api key permissions: %+v", principal.Permissions)
	}

	keys, err := service.ListAPIKeys(ctx, trader.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 1 || keys[0].ID != key.ID {
		t.Fatalf("unexpected api keys: %+v", keys)
	}

	if err := service.RevokeAPIKey(ctx, trader.ID, key.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := service.AuthenticateAPIKey(ctx, secret); !errors.Is(err, ErrInvalidCredential) {
		t.Fatalf("revoked api key error = %v", err)
	}
	if err := service.RevokeAPIKey(ctx, trader.ID, key.ID); err != nil {
		t.Fatalf("idempotent revoke failed: %v", err)
	}
}

func TestAPIKeyRejectsInvalidSecretsPermissionsAndFrozenUsers(t *testing.T) {
	ctx := context.Background()
	users := user.NewService(user.NewMemoryStore())
	trader, err := users.Register(ctx, user.CreateInput{
		Username: "frozen_trader",
		Email:    "frozen-trader@example.com",
		Password: "correct-horse",
	})
	if err != nil {
		t.Fatal(err)
	}
	service := newTestService(t, users)

	if _, _, err := service.CreateAPIKey(
		ctx,
		trader.ID,
		"admin",
		[]Permission{PermissionAPIKeyManage},
	); !errors.Is(err, ErrInvalidPermission) {
		t.Fatalf("managed permission error = %v", err)
	}
	key, secret, err := service.CreateAPIKey(
		ctx,
		trader.ID,
		"orders",
		[]Permission{PermissionOrderWrite},
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.AuthenticateAPIKey(ctx, key.ID+".wrong-secret"); !errors.Is(err, ErrInvalidCredential) {
		t.Fatalf("wrong secret error = %v", err)
	}
	if _, err := service.AuthenticateAPIKey(ctx, "not-an-api-key"); !errors.Is(err, ErrInvalidCredential) {
		t.Fatalf("malformed key error = %v", err)
	}
	corruptID := "cxk_corrupt"
	corruptSecret := "corrupt-secret"
	if err := service.apiKeys.Create(ctx, APIKey{
		ID:         corruptID,
		UserID:     trader.ID,
		Name:       "corrupt",
		SecretHash: sha256.Sum256([]byte(corruptSecret)),
		CreatedAt:  time.Now().UnixMilli(),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := service.AuthenticateAPIKey(ctx, corruptID+"."+corruptSecret); !errors.Is(err, ErrInvalidCredential) {
		t.Fatalf("empty stored permissions error = %v", err)
	}

	if err := users.SetStatus(ctx, trader.ID, user.StatusFrozen); err != nil {
		t.Fatal(err)
	}
	if _, err := service.AuthenticateAPIKey(ctx, secret); !errors.Is(err, user.ErrUserFrozen) {
		t.Fatalf("frozen api key error = %v", err)
	}
}

func TestAPIKeyDefaultsToAllAssignablePermissions(t *testing.T) {
	ctx := context.Background()
	users := user.NewService(user.NewMemoryStore())
	trader, err := users.Register(ctx, user.CreateInput{
		Username: "default_trader",
		Email:    "default-trader@example.com",
		Password: "correct-horse",
	})
	if err != nil {
		t.Fatal(err)
	}
	service := newTestService(t, users)

	key, _, err := service.CreateAPIKey(ctx, trader.ID, "default", nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(key.Permissions) != len(APIKeyPermissionCatalog()) {
		t.Fatalf("permissions = %+v", key.Permissions)
	}
	for _, permission := range APIKeyPermissionCatalog() {
		found := false
		for _, candidate := range key.Permissions {
			if candidate == permission {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("missing permission %s in %+v", permission, key.Permissions)
		}
	}
}

func newTestService(t *testing.T, users *user.Service) *Service {
	t.Helper()
	service, err := NewService(users, NewMemoryAPIKeyStore(), Options{
		SigningKey: []byte("0123456789abcdef0123456789abcdef"),
		SessionTTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	return service
}

func sha256String(value string) string {
	sum := sha256.Sum256([]byte(value))
	return string(sum[:])
}
