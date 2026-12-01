package mysqlstorage

import (
	"context"
	"fmt"
	"os"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/jmoiron/sqlx"
)

type Config struct {
	DSN             string
	MaxOpenConns    int
	MaxIdleConns    int
	ConnMaxLifetime time.Duration
	ConnMaxIdleTime time.Duration
}

func ConfigFromEnv() (Config, error) {
	dsn := os.Getenv("EXCHANGE_MYSQL_DSN")
	if dsn == "" {
		return Config{}, fmt.Errorf("EXCHANGE_MYSQL_DSN is required")
	}
	return Config{
		DSN:             dsn,
		MaxOpenConns:    50,
		MaxIdleConns:    25,
		ConnMaxLifetime: 30 * time.Minute,
		ConnMaxIdleTime: 5 * time.Minute,
	}, nil
}

func OpenFromEnv(ctx context.Context) (*sqlx.DB, error) {
	config, err := ConfigFromEnv()
	if err != nil {
		return nil, err
	}
	return Open(ctx, config)
}

func Open(ctx context.Context, config Config) (*sqlx.DB, error) {
	db, err := sqlx.ConnectContext(ctx, "mysql", config.DSN)
	if err != nil {
		return nil, fmt.Errorf("connect mysql: %w", err)
	}
	db.SetMaxOpenConns(config.MaxOpenConns)
	db.SetMaxIdleConns(config.MaxIdleConns)
	db.SetConnMaxLifetime(config.ConnMaxLifetime)
	db.SetConnMaxIdleTime(config.ConnMaxIdleTime)
	return db, nil
}
