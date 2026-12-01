package mysqlstorage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/user"
	"github.com/go-sql-driver/mysql"
	"github.com/jmoiron/sqlx"
)

type UserDAO struct {
	db *sqlx.DB
}

func NewUserDAO(db *sqlx.DB) *UserDAO {
	return &UserDAO{db: db}
}

func (d *UserDAO) Create(ctx context.Context, u user.User) error {
	const query = `
		INSERT INTO users (
			user_id, username, email, password_hash, status, created_at
		) VALUES (?, ?, ?, ?, ?, ?)`
	if _, err := d.db.ExecContext(ctx, query,
		u.ID, u.Username, u.Email, u.PasswordHash, u.Status, u.CreatedAt,
	); err != nil {
		return mapUserCreateError(err)
	}
	return nil
}

func (d *UserDAO) ByID(ctx context.Context, id int64) (user.User, error) {
	const query = `
		SELECT user_id, username, email, password_hash, status, created_at
		FROM users
		WHERE user_id = ?`
	var result user.User
	err := d.db.QueryRowxContext(ctx, query, id).Scan(
		&result.ID,
		&result.Username,
		&result.Email,
		&result.PasswordHash,
		&result.Status,
		&result.CreatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return user.User{}, user.ErrNotFound
	}
	if err != nil {
		return user.User{}, fmt.Errorf("get user by id: %w", err)
	}
	return result, nil
}

func (d *UserDAO) ByUsername(ctx context.Context, username string) (user.User, error) {
	const query = `
		SELECT user_id, username, email, password_hash, status, created_at
		FROM users
		WHERE username = ?`
	var result user.User
	err := d.db.QueryRowxContext(ctx, query, username).Scan(
		&result.ID,
		&result.Username,
		&result.Email,
		&result.PasswordHash,
		&result.Status,
		&result.CreatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return user.User{}, user.ErrNotFound
	}
	if err != nil {
		return user.User{}, fmt.Errorf("get user by username: %w", err)
	}
	return result, nil
}

func (d *UserDAO) UpdateStatus(ctx context.Context, id int64, status user.Status) error {
	result, err := d.db.ExecContext(ctx, `UPDATE users SET status = ? WHERE user_id = ?`, status, id)
	if err != nil {
		return fmt.Errorf("update user status: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("read updated user count: %w", err)
	}
	if affected == 0 {
		// MySQL reports zero changed rows when the requested status is already
		// present, so distinguish that idempotent case from a missing user.
		if _, err := d.ByID(ctx, id); err != nil {
			return err
		}
	}
	return nil
}

func mapUserCreateError(err error) error {
	var mysqlErr *mysql.MySQLError
	if !errors.As(err, &mysqlErr) || mysqlErr.Number != 1062 {
		return fmt.Errorf("create user: %w", err)
	}
	message := strings.ToLower(mysqlErr.Message)
	switch {
	case strings.Contains(message, "uk_users_username"):
		return user.ErrUsernameTaken
	case strings.Contains(message, "uk_users_email"):
		return user.ErrEmailTaken
	default:
		return user.ErrUserIDTaken
	}
}
