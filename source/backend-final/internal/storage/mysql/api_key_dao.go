package mysqlstorage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/auth"
	"github.com/jmoiron/sqlx"
)

type APIKeyDAO struct {
	db *sqlx.DB
}

func NewAPIKeyDAO(db *sqlx.DB) *APIKeyDAO {
	return &APIKeyDAO{db: db}
}

func (d *APIKeyDAO) Create(ctx context.Context, key auth.APIKey) error {
	permissions, err := json.Marshal(key.Permissions)
	if err != nil {
		return fmt.Errorf("encode api key permissions: %w", err)
	}
	const query = `
		INSERT INTO api_keys (
			api_key_id, user_id, name, secret_hash, permissions, created_at, revoked_at
		) VALUES (?, ?, ?, ?, CONVERT(? USING utf8mb4), ?, ?)`
	if _, err := d.db.ExecContext(ctx, query,
		key.ID,
		key.UserID,
		key.Name,
		key.SecretHash[:],
		permissions,
		key.CreatedAt,
		key.RevokedAt,
	); err != nil {
		return fmt.Errorf("create api key: %w", err)
	}
	return nil
}

func (d *APIKeyDAO) ByID(ctx context.Context, id string) (auth.APIKey, error) {
	const query = `
		SELECT api_key_id, user_id, name, secret_hash, permissions, created_at, revoked_at
		FROM api_keys
		WHERE api_key_id = ?`
	var (
		key         auth.APIKey
		secretHash  []byte
		permissions []byte
	)
	err := d.db.QueryRowxContext(ctx, query, id).Scan(
		&key.ID,
		&key.UserID,
		&key.Name,
		&secretHash,
		&permissions,
		&key.CreatedAt,
		&key.RevokedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return auth.APIKey{}, auth.ErrAPIKeyNotFound
	}
	if err != nil {
		return auth.APIKey{}, fmt.Errorf("get api key: %w", err)
	}
	if len(secretHash) != len(key.SecretHash) {
		return auth.APIKey{}, fmt.Errorf("get api key: invalid secret hash length %d", len(secretHash))
	}
	copy(key.SecretHash[:], secretHash)
	if err := json.Unmarshal(permissions, &key.Permissions); err != nil {
		return auth.APIKey{}, fmt.Errorf("decode api key permissions: %w", err)
	}
	return key, nil
}

func (d *APIKeyDAO) ListByUser(ctx context.Context, userID int64) ([]auth.APIKey, error) {
	const query = `
		SELECT api_key_id, user_id, name, secret_hash, permissions, created_at, revoked_at
		FROM api_keys
		WHERE user_id = ?
		ORDER BY created_at DESC, api_key_id`
	rows, err := d.db.QueryxContext(ctx, query, userID)
	if err != nil {
		return nil, fmt.Errorf("list api keys: %w", err)
	}
	defer rows.Close()

	keys := make([]auth.APIKey, 0)
	for rows.Next() {
		var (
			key         auth.APIKey
			secretHash  []byte
			permissions []byte
		)
		if err := rows.Scan(
			&key.ID,
			&key.UserID,
			&key.Name,
			&secretHash,
			&permissions,
			&key.CreatedAt,
			&key.RevokedAt,
		); err != nil {
			return nil, fmt.Errorf("scan api key: %w", err)
		}
		if len(secretHash) != len(key.SecretHash) {
			return nil, fmt.Errorf("scan api key: invalid secret hash length %d", len(secretHash))
		}
		copy(key.SecretHash[:], secretHash)
		if err := json.Unmarshal(permissions, &key.Permissions); err != nil {
			return nil, fmt.Errorf("decode api key permissions: %w", err)
		}
		keys = append(keys, key)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate api keys: %w", err)
	}
	return keys, nil
}

func (d *APIKeyDAO) Revoke(ctx context.Context, id string, userID int64, revokedAt int64) error {
	result, err := d.db.ExecContext(ctx, `
		UPDATE api_keys
		SET revoked_at = ?
		WHERE api_key_id = ? AND user_id = ? AND revoked_at = 0`,
		revokedAt,
		id,
		userID,
	)
	if err != nil {
		return fmt.Errorf("revoke api key: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("read revoked api key count: %w", err)
	}
	if affected > 0 {
		return nil
	}

	var ownerID int64
	err = d.db.GetContext(ctx, &ownerID,
		`SELECT user_id FROM api_keys WHERE api_key_id = ?`, id,
	)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && ownerID != userID) {
		return auth.ErrAPIKeyNotFound
	}
	if err != nil {
		return fmt.Errorf("check revoked api key ownership: %w", err)
	}
	return nil
}
