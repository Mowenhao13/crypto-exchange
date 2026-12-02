//go:build integration

package mysqlstorage_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/auth"
	mysqlstorage "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/storage/mysql"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/user"
)

func TestAPIKeyDAOAndFrozenUserStatus(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	db := openIntegrationDB(t, ctx)
	resetDatabase(t, db)

	users := user.NewService(mysqlstorage.NewUserDAO(db))
	trader, err := users.Register(ctx, user.CreateInput{
		Username: "api_key_trader",
		Email:    "api-key-trader@example.com",
		Password: "correct-horse",
	})
	if err != nil {
		t.Fatal(err)
	}
	authService, err := auth.NewService(users, mysqlstorage.NewAPIKeyDAO(db), auth.Options{
		SigningKey: []byte("0123456789abcdef0123456789abcdef"),
		SessionTTL: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}

	key, secret, err := authService.CreateAPIKey(
		ctx,
		trader.ID,
		"integration-reader",
		[]auth.Permission{auth.PermissionAccountRead},
	)
	if err != nil {
		t.Fatal(err)
	}
	principal, err := authService.AuthenticateAPIKey(ctx, secret)
	if err != nil {
		t.Fatal(err)
	}
	if principal.UserID != trader.ID {
		t.Fatalf("principal user = %d, want %d", principal.UserID, trader.ID)
	}

	keys, err := authService.ListAPIKeys(ctx, trader.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 1 || keys[0].ID != key.ID {
		t.Fatalf("unexpected API keys: %+v", keys)
	}

	var lookupPlan string
	if err := db.GetContext(ctx, &lookupPlan, `
		EXPLAIN FORMAT=JSON
		SELECT api_key_id
		FROM api_keys
		WHERE api_key_id = ?`,
		key.ID,
	); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(lookupPlan, "PRIMARY") {
		t.Fatalf("api key lookup did not use primary key:\n%s", lookupPlan)
	}
	var listPlan string
	if err := db.GetContext(ctx, &listPlan, `
		EXPLAIN FORMAT=JSON
		SELECT api_key_id
		FROM api_keys
		WHERE user_id = ?
		ORDER BY created_at DESC, api_key_id`,
		trader.ID,
	); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(listPlan, "idx_api_keys_user_created") {
		t.Fatalf("api key list did not use user/created index:\n%s", listPlan)
	}
	var idCollation string
	if err := db.GetContext(ctx, &idCollation, `
		SELECT COLLATION_NAME
		FROM information_schema.COLUMNS
		WHERE TABLE_SCHEMA = DATABASE()
		  AND TABLE_NAME = 'api_keys'
		  AND COLUMN_NAME = 'api_key_id'`,
	); err != nil {
		t.Fatal(err)
	}
	if idCollation != "ascii_bin" {
		t.Fatalf("api_key_id collation = %q, want ascii_bin", idCollation)
	}

	if err := authService.RevokeAPIKey(ctx, trader.ID, key.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := authService.AuthenticateAPIKey(ctx, secret); !errors.Is(err, auth.ErrInvalidCredential) {
		t.Fatalf("revoked API key error = %v", err)
	}

	_, frozenSecret, err := authService.CreateAPIKey(
		ctx,
		trader.ID,
		"integration-frozen",
		[]auth.Permission{auth.PermissionOrderRead},
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := authService.AuthenticateAPIKey(ctx, frozenSecret); err != nil {
		t.Fatalf("active API key before freeze: %v", err)
	}
	if err := users.SetStatus(ctx, trader.ID, user.StatusFrozen); err != nil {
		t.Fatal(err)
	}
	if _, err := authService.AuthenticateAPIKey(ctx, frozenSecret); !errors.Is(err, user.ErrUserFrozen) {
		t.Fatalf("frozen API key error = %v", err)
	}
}
