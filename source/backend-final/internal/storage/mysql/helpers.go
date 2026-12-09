package mysqlstorage

import (
	"context"
	"database/sql/driver"
	"errors"
	"io"
	"net"
	"syscall"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/jmoiron/sqlx"
)

func withTransaction(ctx context.Context, db *sqlx.DB, fn func(*sqlx.Tx) error) error {
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		tx, err := db.BeginTxx(ctx, nil)
		if err != nil {
			if !retryableTransactionError(err) {
				return err
			}
			lastErr = err
			sleepBeforeRetry(ctx, attempt)
			continue
		}
		if err := fn(tx); err != nil {
			_ = tx.Rollback()
			if !retryableTransactionError(err) {
				return err
			}
			lastErr = err
			sleepBeforeRetry(ctx, attempt)
			continue
		}
		if err := tx.Commit(); err != nil {
			if !retryableTransactionError(err) {
				return err
			}
			lastErr = err
			sleepBeforeRetry(ctx, attempt)
			continue
		}
		return nil
	}
	return lastErr
}

func retryableTransactionError(err error) bool {
	if errors.Is(err, driver.ErrBadConn) ||
		errors.Is(err, mysql.ErrInvalidConn) ||
		errors.Is(err, io.EOF) ||
		errors.Is(err, net.ErrClosed) ||
		errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.EPIPE) {
		return true
	}
	var mysqlErr *mysql.MySQLError
	if !errors.As(err, &mysqlErr) {
		return false
	}
	switch mysqlErr.Number {
	case 1205, 1213, 2006, 2013:
		return true
	default:
		return false
	}
}

func sleepBeforeRetry(ctx context.Context, attempt int) {
	timer := time.NewTimer(time.Duration(attempt+1) * 5 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}

func isDuplicateEntry(err error) bool {
	var mysqlErr *mysql.MySQLError
	return errors.As(err, &mysqlErr) && mysqlErr.Number == 1062
}
