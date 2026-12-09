package mysqlstorage

import (
	"database/sql/driver"
	"errors"
	"testing"

	"github.com/go-sql-driver/mysql"
)

func TestRetryableTransactionErrorIncludesConnectionFailures(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "bad connection", err: driver.ErrBadConn, want: true},
		{name: "invalid connection", err: mysql.ErrInvalidConn, want: true},
		{name: "deadlock", err: &mysql.MySQLError{Number: 1213}, want: true},
		{name: "lock timeout", err: &mysql.MySQLError{Number: 1205}, want: true},
		{name: "server gone", err: &mysql.MySQLError{Number: 2006}, want: true},
		{name: "connection lost", err: &mysql.MySQLError{Number: 2013}, want: true},
		{name: "wrapped invalid", err: errors.Join(errors.New("transaction"), mysql.ErrInvalidConn), want: true},
		{name: "domain error", err: errors.New("insufficient funds"), want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := retryableTransactionError(test.err); got != test.want {
				t.Fatalf("retryable=%v want=%v", got, test.want)
			}
		})
	}
}
