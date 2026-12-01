package mysqlstorage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"

	"github.com/anthdm/crypto-exchange/internal/account"
	"github.com/jmoiron/sqlx"
)

type AccountDAO struct {
	db *sqlx.DB
}

type balanceRow struct {
	UserID    int64  `db:"user_id"`
	Currency  string `db:"currency"`
	Available int64  `db:"available"`
	Frozen    int64  `db:"frozen"`
	UpdatedAt int64  `db:"updated_at"`
}

type reservationRow struct {
	UserID    int64  `db:"user_id"`
	Currency  string `db:"currency"`
	Amount    int64  `db:"amount"`
	Remaining int64  `db:"remaining"`
}

type settlementRow struct {
	ToUserID int64 `db:"to_user_id"`
	Amount   int64 `db:"amount"`
}

type ledgerRow struct {
	ID             int64  `db:"id"`
	Reference      string `db:"reference"`
	ReservationID  string `db:"reservation_id"`
	Kind           string `db:"kind"`
	UserID         int64  `db:"user_id"`
	Currency       string `db:"currency"`
	AvailableDelta int64  `db:"available_delta"`
	FrozenDelta    int64  `db:"frozen_delta"`
	CreatedAt      int64  `db:"created_at"`
}

func NewAccountDAO(db *sqlx.DB) *AccountDAO {
	return &AccountDAO{db: db}
}

func (d *AccountDAO) EnsureAccount(ctx context.Context, userID int64, currency string, updatedAt int64) (account.Balance, error) {
	const query = `
		INSERT INTO user_assets (user_id, currency, available, frozen, updated_at)
		VALUES (?, ?, 0, 0, ?)
		ON DUPLICATE KEY UPDATE user_id = VALUES(user_id)`
	if _, err := d.db.ExecContext(ctx, query, userID, currency, updatedAt); err != nil {
		return account.Balance{}, fmt.Errorf("ensure account: %w", err)
	}
	return d.Balance(ctx, userID, currency)
}

func (d *AccountDAO) Deposit(ctx context.Context, userID int64, currency string, amount account.Amount, createdAt int64) (account.Balance, error) {
	var balance account.Balance
	err := withTransaction(ctx, d.db, func(tx *sqlx.Tx) error {
		current, err := getBalanceForUpdate(ctx, tx, userID, currency)
		if err != nil {
			return err
		}
		if current.Available > math.MaxInt64-amount {
			return account.ErrAmountOverflow
		}
		current.Available += amount
		current.UpdatedAt = createdAt
		if err := updateBalance(ctx, tx, current); err != nil {
			return err
		}
		if err := insertLedgerEntry(ctx, tx, account.LedgerEntry{
			Reference:      "deposit",
			Kind:           account.EntryDeposit,
			UserID:         userID,
			Currency:       currency,
			AvailableDelta: amount,
			CreatedAt:      createdAt,
		}); err != nil {
			return err
		}
		balance = current
		return nil
	})
	return balance, err
}

func (d *AccountDAO) Balance(ctx context.Context, userID int64, currency string) (account.Balance, error) {
	var row balanceRow
	const query = `
		SELECT user_id, currency, available, frozen, updated_at
		FROM user_assets
		WHERE user_id = ? AND currency = ?`
	if err := d.db.GetContext(ctx, &row, query, userID, currency); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return account.Balance{}, account.ErrAccountNotFound
		}
		return account.Balance{}, fmt.Errorf("get account balance: %w", err)
	}
	return row.balance(), nil
}

func (d *AccountDAO) ListBalances(ctx context.Context, userID int64) ([]account.Balance, error) {
	const query = `
		SELECT user_id, currency, available, frozen, updated_at
		FROM user_assets
		WHERE user_id = ?
		ORDER BY currency`
	var rows []balanceRow
	if err := d.db.SelectContext(ctx, &rows, query, userID); err != nil {
		return nil, fmt.Errorf("list account balances: %w", err)
	}
	balances := make([]account.Balance, len(rows))
	for i, row := range rows {
		balances[i] = row.balance()
	}
	return balances, nil
}

func (d *AccountDAO) Reserve(ctx context.Context, reservationID string, userID int64, currency string, amount account.Amount, createdAt int64) error {
	err := withTransaction(ctx, d.db, func(tx *sqlx.Tx) error {
		existing, err := getReservationForUpdate(ctx, tx, reservationID)
		if err == nil {
			if existing.UserID == userID && existing.Currency == currency && existing.Amount == int64(amount) {
				return nil
			}
			return account.ErrReservationConflict
		}
		if !errors.Is(err, account.ErrReservationNotFound) {
			return err
		}

		balance, err := getBalanceForUpdate(ctx, tx, userID, currency)
		if err != nil {
			return err
		}
		if balance.Available < amount {
			return account.ErrInsufficientFunds
		}
		if balance.Frozen > math.MaxInt64-amount {
			return account.ErrAmountOverflow
		}

		balance.Available -= amount
		balance.Frozen += amount
		balance.UpdatedAt = createdAt
		if err := updateBalance(ctx, tx, balance); err != nil {
			return err
		}
		const insertReservation = `
			INSERT INTO account_reservations (
				reservation_id, user_id, currency, amount, remaining, created_at, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, ?)`
		if _, err := tx.ExecContext(ctx, insertReservation,
			reservationID, userID, currency, amount, amount, createdAt, createdAt,
		); err != nil {
			return err
		}
		return insertLedgerEntry(ctx, tx, account.LedgerEntry{
			Reference:      reservationID,
			ReservationID:  reservationID,
			Kind:           account.EntryReserve,
			UserID:         userID,
			Currency:       currency,
			AvailableDelta: -amount,
			FrozenDelta:    amount,
			CreatedAt:      createdAt,
		})
	})
	if !isDuplicateEntry(err) {
		return err
	}

	existing, lookupErr := d.reservation(ctx, reservationID)
	if lookupErr != nil {
		return lookupErr
	}
	if existing.UserID == userID && existing.Currency == currency && existing.Amount == int64(amount) {
		return nil
	}
	return account.ErrReservationConflict
}

func (d *AccountDAO) ReleaseReservation(ctx context.Context, reservationID string, createdAt int64) (account.Amount, error) {
	var released account.Amount
	err := withTransaction(ctx, d.db, func(tx *sqlx.Tx) error {
		reservation, err := getReservationForUpdate(ctx, tx, reservationID)
		if err != nil {
			return err
		}
		balance, err := getBalanceForUpdate(ctx, tx, reservation.UserID, reservation.Currency)
		if err != nil {
			return err
		}
		released = account.Amount(reservation.Remaining)
		if balance.Available > math.MaxInt64-released {
			return account.ErrAmountOverflow
		}
		balance.Frozen -= released
		balance.Available += released
		balance.UpdatedAt = createdAt
		if err := updateBalance(ctx, tx, balance); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM account_reservations WHERE reservation_id = ?`, reservationID); err != nil {
			return err
		}
		if released == 0 {
			return nil
		}
		return insertLedgerEntry(ctx, tx, account.LedgerEntry{
			Reference:      reservationID,
			ReservationID:  reservationID,
			Kind:           account.EntryRelease,
			UserID:         reservation.UserID,
			Currency:       reservation.Currency,
			AvailableDelta: released,
			FrozenDelta:    -released,
			CreatedAt:      createdAt,
		})
	})
	return released, err
}

func (d *AccountDAO) SettleReservation(ctx context.Context, reference, reservationID string, toUserID int64, amount account.Amount, createdAt int64) error {
	return withTransaction(ctx, d.db, func(tx *sqlx.Tx) error {
		const settlementQuery = `
			SELECT to_user_id, amount
			FROM account_settlements
			WHERE reference = ? AND reservation_id = ?
			FOR UPDATE`
		var existing settlementRow
		err := tx.GetContext(ctx, &existing, settlementQuery, reference, reservationID)
		if err == nil {
			if existing.ToUserID == toUserID && existing.Amount == int64(amount) {
				return nil
			}
			return account.ErrSettlementConflict
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}

		reservation, err := getReservationForUpdate(ctx, tx, reservationID)
		if err != nil {
			return err
		}
		if reservation.Remaining < int64(amount) {
			return account.ErrInsufficientFunds
		}

		fromBalance, toBalance, err := lockSettlementBalances(ctx, tx, reservation, toUserID)
		if err != nil {
			return err
		}
		if toBalance.Available > math.MaxInt64-amount {
			return account.ErrAmountOverflow
		}

		if reservation.UserID == toUserID {
			toBalance.Frozen -= amount
			toBalance.Available += amount
			toBalance.UpdatedAt = createdAt
			if err := updateBalance(ctx, tx, toBalance); err != nil {
				return err
			}
		} else {
			fromBalance.Frozen -= amount
			fromBalance.UpdatedAt = createdAt
			toBalance.Available += amount
			toBalance.UpdatedAt = createdAt
			if err := updateBalance(ctx, tx, fromBalance); err != nil {
				return err
			}
			if err := updateBalance(ctx, tx, toBalance); err != nil {
				return err
			}
		}

		if _, err := tx.ExecContext(ctx,
			`UPDATE account_reservations SET remaining = remaining - ?, updated_at = ? WHERE reservation_id = ?`,
			amount, createdAt, reservationID,
		); err != nil {
			return err
		}
		const insertSettlement = `
			INSERT INTO account_settlements (
				reference, reservation_id, to_user_id, currency, amount, created_at
			) VALUES (?, ?, ?, ?, ?, ?)`
		if _, err := tx.ExecContext(ctx, insertSettlement,
			reference, reservationID, toUserID, reservation.Currency, amount, createdAt,
		); err != nil {
			return err
		}
		if err := insertLedgerEntry(ctx, tx, account.LedgerEntry{
			Reference:     reference,
			ReservationID: reservationID,
			Kind:          account.EntrySettlementDebit,
			UserID:        reservation.UserID,
			Currency:      reservation.Currency,
			FrozenDelta:   -amount,
			CreatedAt:     createdAt,
		}); err != nil {
			return err
		}
		return insertLedgerEntry(ctx, tx, account.LedgerEntry{
			Reference:      reference,
			ReservationID:  reservationID,
			Kind:           account.EntrySettlementCredit,
			UserID:         toUserID,
			Currency:       reservation.Currency,
			AvailableDelta: amount,
			CreatedAt:      createdAt,
		})
	})
}

func (d *AccountDAO) Ledger(ctx context.Context) ([]account.LedgerEntry, error) {
	const query = `
		SELECT id, reference, reservation_id, kind, user_id, currency,
		       available_delta, frozen_delta, created_at
		FROM ledger_entries
		ORDER BY id`
	var rows []ledgerRow
	if err := d.db.SelectContext(ctx, &rows, query); err != nil {
		return nil, fmt.Errorf("list ledger entries: %w", err)
	}
	entries := make([]account.LedgerEntry, len(rows))
	for i, row := range rows {
		entries[i] = account.LedgerEntry{
			ID:             row.ID,
			Reference:      row.Reference,
			ReservationID:  row.ReservationID,
			Kind:           account.EntryKind(row.Kind),
			UserID:         row.UserID,
			Currency:       row.Currency,
			AvailableDelta: account.Amount(row.AvailableDelta),
			FrozenDelta:    account.Amount(row.FrozenDelta),
			CreatedAt:      row.CreatedAt,
		}
	}
	return entries, nil
}

func (d *AccountDAO) reservation(ctx context.Context, reservationID string) (reservationRow, error) {
	const query = `
		SELECT user_id, currency, amount, remaining
		FROM account_reservations
		WHERE reservation_id = ?`
	var row reservationRow
	if err := d.db.GetContext(ctx, &row, query, reservationID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return reservationRow{}, account.ErrReservationNotFound
		}
		return reservationRow{}, err
	}
	return row, nil
}

func (r balanceRow) balance() account.Balance {
	return account.Balance{
		UserID:    r.UserID,
		Currency:  r.Currency,
		Available: account.Amount(r.Available),
		Frozen:    account.Amount(r.Frozen),
		UpdatedAt: r.UpdatedAt,
	}
}

func getBalanceForUpdate(ctx context.Context, tx *sqlx.Tx, userID int64, currency string) (account.Balance, error) {
	const query = `
		SELECT user_id, currency, available, frozen, updated_at
		FROM user_assets
		WHERE user_id = ? AND currency = ?
		FOR UPDATE`
	var row balanceRow
	if err := tx.GetContext(ctx, &row, query, userID, currency); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return account.Balance{}, account.ErrAccountNotFound
		}
		return account.Balance{}, err
	}
	return row.balance(), nil
}

func getReservationForUpdate(ctx context.Context, tx *sqlx.Tx, reservationID string) (reservationRow, error) {
	const query = `
		SELECT user_id, currency, amount, remaining
		FROM account_reservations
		WHERE reservation_id = ?
		FOR UPDATE`
	var row reservationRow
	if err := tx.GetContext(ctx, &row, query, reservationID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return reservationRow{}, account.ErrReservationNotFound
		}
		return reservationRow{}, err
	}
	return row, nil
}

func updateBalance(ctx context.Context, tx *sqlx.Tx, balance account.Balance) error {
	const query = `
		UPDATE user_assets
		SET available = ?, frozen = ?, updated_at = ?
		WHERE user_id = ? AND currency = ?`
	if _, err := tx.ExecContext(ctx, query,
		balance.Available, balance.Frozen, balance.UpdatedAt, balance.UserID, balance.Currency,
	); err != nil {
		return fmt.Errorf("update account balance: %w", err)
	}
	return nil
}

func insertLedgerEntry(ctx context.Context, tx *sqlx.Tx, entry account.LedgerEntry) error {
	const query = `
		INSERT INTO ledger_entries (
			reference, reservation_id, kind, user_id, currency,
			available_delta, frozen_delta, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`
	if _, err := tx.ExecContext(ctx, query,
		entry.Reference,
		entry.ReservationID,
		entry.Kind,
		entry.UserID,
		entry.Currency,
		entry.AvailableDelta,
		entry.FrozenDelta,
		entry.CreatedAt,
	); err != nil {
		return fmt.Errorf("insert ledger entry: %w", err)
	}
	return nil
}

func lockSettlementBalances(ctx context.Context, tx *sqlx.Tx, reservation reservationRow, toUserID int64) (account.Balance, account.Balance, error) {
	if reservation.UserID == toUserID {
		balance, err := getBalanceForUpdate(ctx, tx, toUserID, reservation.Currency)
		return balance, balance, err
	}

	var fromBalance account.Balance
	var toBalance account.Balance
	var err error
	if reservation.UserID < toUserID {
		fromBalance, err = getBalanceForUpdate(ctx, tx, reservation.UserID, reservation.Currency)
		if err != nil {
			return account.Balance{}, account.Balance{}, err
		}
		toBalance, err = getBalanceForUpdate(ctx, tx, toUserID, reservation.Currency)
	} else {
		toBalance, err = getBalanceForUpdate(ctx, tx, toUserID, reservation.Currency)
		if err != nil {
			return account.Balance{}, account.Balance{}, err
		}
		fromBalance, err = getBalanceForUpdate(ctx, tx, reservation.UserID, reservation.Currency)
	}
	return fromBalance, toBalance, err
}
