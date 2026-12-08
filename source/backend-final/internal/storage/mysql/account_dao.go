package mysqlstorage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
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
	ReservationID string `db:"reservation_id"`
	UserID        int64  `db:"user_id"`
	Currency      string `db:"currency"`
	Amount        int64  `db:"amount"`
	Remaining     int64  `db:"remaining"`
}

type settlementRow struct {
	ToUserID int64 `db:"to_user_id"`
	Amount   int64 `db:"amount"`
}

type tradeSettlementRow struct {
	Reference               string `db:"reference"`
	BuyerUserID             int64  `db:"buyer_user_id"`
	SellerUserID            int64  `db:"seller_user_id"`
	BuyerQuoteReservationID string `db:"buyer_quote_reservation_id"`
	SellerBaseReservationID string `db:"seller_base_reservation_id"`
	BaseCurrency            string `db:"base_currency"`
	QuoteCurrency           string `db:"quote_currency"`
	BaseAmount              int64  `db:"base_amount"`
	QuoteAmount             int64  `db:"quote_amount"`
}

type assetKey struct {
	userID   int64
	currency string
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

type accountOperationRow struct {
	OperationID   string `db:"operation_id"`
	Kind          string `db:"kind"`
	ReservationID string `db:"reservation_id"`
	UserID        int64  `db:"user_id"`
	Currency      string `db:"currency"`
	Amount        int64  `db:"amount"`
}

func NewAccountDAO(db *sqlx.DB) *AccountDAO {
	return &AccountDAO{db: db}
}

func (d *AccountDAO) EnsureAccount(ctx context.Context, userID int64, currency string, updatedAt int64) (account.BalanceSnapshot, error) {
	return ensureAccount(ctx, d.db, userID, currency, updatedAt)
}

func (d *AccountDAO) EnsureAccounts(
	ctx context.Context,
	userID int64,
	currencies []string,
	updatedAt int64,
) ([]account.BalanceSnapshot, error) {
	balances := make([]account.BalanceSnapshot, 0, len(currencies))
	err := withTransaction(ctx, d.db, func(tx *sqlx.Tx) error {
		for _, currency := range currencies {
			balance, err := ensureAccount(ctx, tx, userID, currency, updatedAt)
			if err != nil {
				return err
			}
			balances = append(balances, balance)
		}
		return nil
	})
	return balances, err
}

func (d *AccountDAO) CreditDeposit(
	ctx context.Context,
	reference string,
	userID int64,
	currency string,
	amount account.Amount,
	createdAt int64,
) (account.BalanceSnapshot, error) {
	var balance account.BalanceSnapshot
	err := withTransaction(ctx, d.db, func(tx *sqlx.Tx) error {
		var err error
		balance, err = creditDepositTx(
			ctx,
			tx,
			reference,
			userID,
			currency,
			amount,
			createdAt,
		)
		return err
	})
	return balance, err
}

func (d *AccountDAO) Balance(ctx context.Context, userID int64, currency string) (account.BalanceSnapshot, error) {
	return balance(ctx, d.db, userID, currency)
}

func (d *AccountDAO) ListBalances(ctx context.Context, userID int64) ([]account.BalanceSnapshot, error) {
	return listBalances(ctx, d.db, userID)
}

func (d *AccountDAO) Reserve(ctx context.Context, reservationID string, userID int64, currency string, amount account.Amount, createdAt int64) error {
	err := withTransaction(ctx, d.db, func(tx *sqlx.Tx) error {
		return reserveTx(ctx, tx, reservationID, userID, currency, amount, createdAt)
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
		var err error
		released, err = releaseReservationTx(ctx, tx, reservationID, createdAt)
		return err
	})
	return released, err
}

func (d *AccountDAO) SettleWithdrawal(
	ctx context.Context,
	reference string,
	reservationID string,
	createdAt int64,
) error {
	return withTransaction(ctx, d.db, func(tx *sqlx.Tx) error {
		return settleWithdrawalTx(ctx, tx, reference, reservationID, createdAt)
	})
}

func (d *AccountDAO) ReleaseWithdrawal(
	ctx context.Context,
	reference string,
	reservationID string,
	createdAt int64,
) error {
	return withTransaction(ctx, d.db, func(tx *sqlx.Tx) error {
		return releaseWithdrawalTx(ctx, tx, reference, reservationID, createdAt)
	})
}

func (d *AccountDAO) SettleReservation(ctx context.Context, reference, reservationID string, toUserID int64, amount account.Amount, createdAt int64) error {
	return withTransaction(ctx, d.db, func(tx *sqlx.Tx) error {
		return settleReservationTx(
			ctx,
			tx,
			reference,
			reservationID,
			toUserID,
			amount,
			createdAt,
		)
	})
}

func (d *AccountDAO) SettleTrade(ctx context.Context, settlement account.TradeSettlement, createdAt int64) error {
	return withTransaction(ctx, d.db, func(tx *sqlx.Tx) error {
		return settleTradeTx(ctx, tx, settlement, createdAt)
	})
}

func (d *AccountDAO) SettleTrades(
	ctx context.Context,
	settlements []account.TradeSettlement,
	createdAt int64,
) error {
	return withTransaction(ctx, d.db, func(tx *sqlx.Tx) error {
		for _, settlement := range settlements {
			if err := settleTradeTx(ctx, tx, settlement, createdAt); err != nil {
				return err
			}
		}
		return nil
	})
}

func (d *AccountDAO) Ledger(ctx context.Context) ([]account.LedgerEntry, error) {
	return ledger(ctx, d.db)
}

type accountQuerier interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	GetContext(ctx context.Context, dest any, query string, args ...any) error
	SelectContext(ctx context.Context, dest any, query string, args ...any) error
}

func ensureAccount(
	ctx context.Context,
	queryer accountQuerier,
	userID int64,
	currency string,
	updatedAt int64,
) (account.BalanceSnapshot, error) {
	const query = `
		INSERT INTO user_assets (user_id, currency, available, frozen, updated_at)
		VALUES (?, ?, 0, 0, ?)
		ON DUPLICATE KEY UPDATE user_id = VALUES(user_id)`
	if _, err := queryer.ExecContext(ctx, query, userID, currency, updatedAt); err != nil {
		return account.BalanceSnapshot{}, fmt.Errorf("ensure account: %w", err)
	}
	return balance(ctx, queryer, userID, currency)
}

func creditDepositTx(
	ctx context.Context,
	tx *sqlx.Tx,
	reference string,
	userID int64,
	currency string,
	amount account.Amount,
	createdAt int64,
) (account.BalanceSnapshot, error) {
	current, err := getBalanceForUpdate(ctx, tx, userID, currency)
	if err != nil {
		return account.BalanceSnapshot{}, err
	}
	existing, err := getAccountOperationForUpdate(ctx, tx, reference)
	if err == nil {
		if existing.matches(string(account.EntryDeposit), "", userID, currency, int64(amount)) {
			return current, nil
		}
		return account.BalanceSnapshot{}, account.ErrOperationConflict
	}
	if !errors.Is(err, account.ErrOperationNotFound) {
		return account.BalanceSnapshot{}, err
	}
	if current.Available > math.MaxInt64-amount {
		return account.BalanceSnapshot{}, account.ErrAmountOverflow
	}
	current.Available += amount
	current.UpdatedAt = createdAt
	if err := updateBalance(ctx, tx, current); err != nil {
		return account.BalanceSnapshot{}, err
	}
	if err := insertAccountOperation(ctx, tx, accountOperationRow{
		OperationID: reference,
		Kind:        string(account.EntryDeposit),
		UserID:      userID,
		Currency:    currency,
		Amount:      int64(amount),
	}, createdAt); err != nil {
		return account.BalanceSnapshot{}, err
	}
	if err := insertLedgerEntry(ctx, tx, account.LedgerEntry{
		Reference:      reference,
		Kind:           account.EntryDeposit,
		UserID:         userID,
		Currency:       currency,
		AvailableDelta: amount,
		CreatedAt:      createdAt,
	}); err != nil {
		return account.BalanceSnapshot{}, err
	}
	return current, nil
}

func balance(
	ctx context.Context,
	queryer accountQuerier,
	userID int64,
	currency string,
) (account.BalanceSnapshot, error) {
	var row balanceRow
	const query = `
		SELECT user_id, currency, available, frozen, updated_at
		FROM user_assets
		WHERE user_id = ? AND currency = ?`
	if err := queryer.GetContext(ctx, &row, query, userID, currency); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return account.BalanceSnapshot{}, account.ErrAccountNotFound
		}
		return account.BalanceSnapshot{}, fmt.Errorf("get account balance: %w", err)
	}
	return row.balance(), nil
}

func listBalances(
	ctx context.Context,
	queryer accountQuerier,
	userID int64,
) ([]account.BalanceSnapshot, error) {
	const query = `
		SELECT user_id, currency, available, frozen, updated_at
		FROM user_assets
		WHERE user_id = ?
		ORDER BY currency`
	var rows []balanceRow
	if err := queryer.SelectContext(ctx, &rows, query, userID); err != nil {
		return nil, fmt.Errorf("list account balances: %w", err)
	}
	balances := make([]account.BalanceSnapshot, len(rows))
	for i, row := range rows {
		balances[i] = row.balance()
	}
	return balances, nil
}

func reserveTx(
	ctx context.Context,
	tx *sqlx.Tx,
	reservationID string,
	userID int64,
	currency string,
	amount account.Amount,
	createdAt int64,
) error {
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

	current, err := getBalanceForUpdate(ctx, tx, userID, currency)
	if err != nil {
		return err
	}
	if current.Available < amount {
		return account.ErrInsufficientFunds
	}
	if current.Frozen > math.MaxInt64-amount {
		return account.ErrAmountOverflow
	}

	current.Available -= amount
	current.Frozen += amount
	current.UpdatedAt = createdAt
	if err := updateBalance(ctx, tx, current); err != nil {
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
}

func releaseReservationTx(
	ctx context.Context,
	tx *sqlx.Tx,
	reservationID string,
	createdAt int64,
) (account.Amount, error) {
	reservation, err := getReservationForUpdate(ctx, tx, reservationID)
	if err != nil {
		return 0, err
	}
	current, err := getBalanceForUpdate(ctx, tx, reservation.UserID, reservation.Currency)
	if err != nil {
		return 0, err
	}
	released := account.Amount(reservation.Remaining)
	if current.Available > math.MaxInt64-released {
		return 0, account.ErrAmountOverflow
	}
	current.Frozen -= released
	current.Available += released
	current.UpdatedAt = createdAt
	if err := updateBalance(ctx, tx, current); err != nil {
		return 0, err
	}
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM account_reservations WHERE reservation_id = ?`,
		reservationID,
	); err != nil {
		return 0, err
	}
	if released == 0 {
		return released, nil
	}
	return released, insertLedgerEntry(ctx, tx, account.LedgerEntry{
		Reference:      reservationID,
		ReservationID:  reservationID,
		Kind:           account.EntryRelease,
		UserID:         reservation.UserID,
		Currency:       reservation.Currency,
		AvailableDelta: released,
		FrozenDelta:    -released,
		CreatedAt:      createdAt,
	})
}

func reserveReservationsTx(
	ctx context.Context,
	tx *sqlx.Tx,
	requests []account.ReservationRequest,
	createdAt int64,
) ([]error, error) {
	results := make([]error, len(requests))
	if len(requests) == 0 {
		return results, nil
	}

	reservationIDs := make([]string, 0, len(requests))
	for _, request := range requests {
		reservationIDs = append(reservationIDs, request.ReservationID)
	}
	existing, err := lockReservationsByIDs(ctx, tx, reservationIDs)
	if err != nil {
		return results, err
	}

	keys := make([]assetKey, 0, len(requests))
	for _, request := range requests {
		keys = append(keys, assetKey{userID: request.UserID, currency: request.Currency})
	}
	balances, err := lockAssetBalancesByKeys(ctx, tx, keys)
	if err != nil {
		return results, err
	}

	successful := make(map[string]account.ReservationRequest, len(requests))
	modified := make(map[assetKey]struct{}, len(balances))
	reservations := make([]account.ReservationRequest, 0, len(requests))
	ledgerEntries := make([]account.LedgerEntry, 0, len(requests))
	for i, request := range requests {
		if request.Amount <= 0 {
			results[i] = account.ErrInvalidAmount
			continue
		}
		if reservation, ok := existing[request.ReservationID]; ok {
			if reservationMatchesRequest(reservation, request) {
				continue
			}
			results[i] = account.ErrReservationConflict
			continue
		}
		if reserved, ok := successful[request.ReservationID]; ok {
			if reservationRequestMatches(reserved, request) {
				continue
			}
			results[i] = account.ErrReservationConflict
			continue
		}

		key := assetKey{userID: request.UserID, currency: request.Currency}
		current, ok := balances[key]
		if !ok {
			results[i] = account.ErrAccountNotFound
			continue
		}
		if current.Available < request.Amount {
			results[i] = account.ErrInsufficientFunds
			continue
		}
		if current.Frozen > math.MaxInt64-request.Amount {
			results[i] = account.ErrAmountOverflow
			continue
		}

		current.Available -= request.Amount
		current.Frozen += request.Amount
		current.UpdatedAt = createdAt
		balances[key] = current
		modified[key] = struct{}{}
		successful[request.ReservationID] = request
		reservations = append(reservations, request)
		ledgerEntries = append(ledgerEntries, account.LedgerEntry{
			Reference:      request.ReservationID,
			ReservationID:  request.ReservationID,
			Kind:           account.EntryReserve,
			UserID:         request.UserID,
			Currency:       request.Currency,
			AvailableDelta: -request.Amount,
			FrozenDelta:    request.Amount,
			CreatedAt:      createdAt,
		})
	}

	if err := updateModifiedBalances(ctx, tx, balances, modified); err != nil {
		return results, err
	}
	if err := insertReservationRows(ctx, tx, reservations, createdAt); err != nil {
		return results, err
	}
	if err := insertLedgerEntries(ctx, tx, ledgerEntries); err != nil {
		return results, err
	}
	return results, nil
}

func releaseReservationsTx(
	ctx context.Context,
	tx *sqlx.Tx,
	reservationIDs []string,
	createdAt int64,
) ([]account.Amount, []error, error) {
	amounts := make([]account.Amount, len(reservationIDs))
	results := make([]error, len(reservationIDs))
	if len(reservationIDs) == 0 {
		return amounts, results, nil
	}

	existing, err := lockReservationsByIDs(ctx, tx, reservationIDs)
	if err != nil {
		return amounts, results, err
	}
	keys := make([]assetKey, 0, len(reservationIDs))
	seenForBalances := make(map[string]struct{}, len(reservationIDs))
	for _, reservationID := range reservationIDs {
		reservation, ok := existing[reservationID]
		if !ok {
			continue
		}
		if _, seen := seenForBalances[reservationID]; seen {
			continue
		}
		seenForBalances[reservationID] = struct{}{}
		keys = append(keys, assetKey{
			userID:   reservation.UserID,
			currency: reservation.Currency,
		})
	}
	balances, err := lockAssetBalancesByKeys(ctx, tx, keys)
	if err != nil {
		return amounts, results, err
	}

	releasedSet := make(map[string]struct{}, len(reservationIDs))
	modified := make(map[assetKey]struct{}, len(balances))
	releasedIDs := make([]string, 0, len(reservationIDs))
	ledgerEntries := make([]account.LedgerEntry, 0, len(reservationIDs))
	for i, reservationID := range reservationIDs {
		if _, releasedBefore := releasedSet[reservationID]; releasedBefore {
			results[i] = account.ErrReservationNotFound
			continue
		}

		reservation, ok := existing[reservationID]
		if !ok {
			results[i] = account.ErrReservationNotFound
			continue
		}
		key := assetKey{userID: reservation.UserID, currency: reservation.Currency}
		current, ok := balances[key]
		if !ok {
			results[i] = account.ErrAccountNotFound
			continue
		}
		released := account.Amount(reservation.Remaining)
		if current.Available > math.MaxInt64-released {
			results[i] = account.ErrAmountOverflow
			continue
		}
		if current.Frozen < released {
			results[i] = account.ErrInsufficientFrozen
			continue
		}

		current.Frozen -= released
		current.Available += released
		current.UpdatedAt = createdAt
		balances[key] = current
		modified[key] = struct{}{}
		releasedSet[reservationID] = struct{}{}
		amounts[i] = released
		releasedIDs = append(releasedIDs, reservationID)
		if released == 0 {
			continue
		}
		ledgerEntries = append(ledgerEntries, account.LedgerEntry{
			Reference:      reservationID,
			ReservationID:  reservationID,
			Kind:           account.EntryRelease,
			UserID:         reservation.UserID,
			Currency:       reservation.Currency,
			AvailableDelta: released,
			FrozenDelta:    -released,
			CreatedAt:      createdAt,
		})
	}

	if err := updateModifiedBalances(ctx, tx, balances, modified); err != nil {
		return amounts, results, err
	}
	if err := deleteReservationRows(ctx, tx, releasedIDs); err != nil {
		return amounts, results, err
	}
	if err := insertLedgerEntries(ctx, tx, ledgerEntries); err != nil {
		return amounts, results, err
	}
	return amounts, results, nil
}

func settleWithdrawalTx(
	ctx context.Context,
	tx *sqlx.Tx,
	reference string,
	reservationID string,
	createdAt int64,
) error {
	reservation, err := getReservationForUpdate(ctx, tx, reservationID)
	if err != nil {
		if !errors.Is(err, account.ErrReservationNotFound) {
			return err
		}
		return idempotentAccountOperation(
			ctx,
			tx,
			reference,
			string(account.EntryWithdrawal),
			reservationID,
		)
	}

	existing, err := getAccountOperationForUpdate(ctx, tx, reference)
	if err == nil {
		if existing.matches(
			string(account.EntryWithdrawal),
			reservationID,
			reservation.UserID,
			reservation.Currency,
			reservation.Amount,
		) {
			return nil
		}
		return account.ErrOperationConflict
	}
	if !errors.Is(err, account.ErrOperationNotFound) {
		return err
	}
	if reservation.Remaining <= 0 || reservation.Remaining != reservation.Amount {
		return account.ErrReservationConflict
	}
	remaining := account.Amount(reservation.Remaining)

	current, err := getBalanceForUpdate(ctx, tx, reservation.UserID, reservation.Currency)
	if err != nil {
		return err
	}
	if current.Frozen < remaining {
		return account.ErrInsufficientFrozen
	}
	current.Frozen -= remaining
	current.UpdatedAt = createdAt
	if err := updateBalance(ctx, tx, current); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE account_reservations SET remaining = 0, updated_at = ? WHERE reservation_id = ?`,
		createdAt, reservationID,
	); err != nil {
		return err
	}
	if err := insertAccountOperation(ctx, tx, accountOperationRow{
		OperationID:   reference,
		Kind:          string(account.EntryWithdrawal),
		ReservationID: reservationID,
		UserID:        reservation.UserID,
		Currency:      reservation.Currency,
		Amount:        reservation.Amount,
	}, createdAt); err != nil {
		return err
	}
	return insertLedgerEntry(ctx, tx, account.LedgerEntry{
		Reference:     reference,
		ReservationID: reservationID,
		Kind:          account.EntryWithdrawal,
		UserID:        reservation.UserID,
		Currency:      reservation.Currency,
		FrozenDelta:   -remaining,
		CreatedAt:     createdAt,
	})
}

func releaseWithdrawalTx(
	ctx context.Context,
	tx *sqlx.Tx,
	reference string,
	reservationID string,
	createdAt int64,
) error {
	reservation, err := getReservationForUpdate(ctx, tx, reservationID)
	if err != nil {
		if !errors.Is(err, account.ErrReservationNotFound) {
			return err
		}
		return idempotentAccountOperation(
			ctx,
			tx,
			reference,
			string(account.EntryRelease),
			reservationID,
		)
	}

	existing, err := getAccountOperationForUpdate(ctx, tx, reference)
	if err == nil {
		if existing.matches(
			string(account.EntryRelease),
			reservationID,
			reservation.UserID,
			reservation.Currency,
			reservation.Amount,
		) {
			return nil
		}
		return account.ErrOperationConflict
	}
	if !errors.Is(err, account.ErrOperationNotFound) {
		return err
	}
	remaining := account.Amount(reservation.Remaining)

	current, err := getBalanceForUpdate(ctx, tx, reservation.UserID, reservation.Currency)
	if err != nil {
		return err
	}
	if current.Frozen < remaining {
		return account.ErrInsufficientFrozen
	}
	if current.Available > math.MaxInt64-remaining {
		return account.ErrAmountOverflow
	}
	current.Frozen -= remaining
	current.Available += remaining
	current.UpdatedAt = createdAt
	if err := updateBalance(ctx, tx, current); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM account_reservations WHERE reservation_id = ?`,
		reservationID,
	); err != nil {
		return err
	}
	if err := insertAccountOperation(ctx, tx, accountOperationRow{
		OperationID:   reference,
		Kind:          string(account.EntryRelease),
		ReservationID: reservationID,
		UserID:        reservation.UserID,
		Currency:      reservation.Currency,
		Amount:        reservation.Amount,
	}, createdAt); err != nil {
		return err
	}
	if reservation.Remaining == 0 {
		return nil
	}
	return insertLedgerEntry(ctx, tx, account.LedgerEntry{
		Reference:      reference,
		ReservationID:  reservationID,
		Kind:           account.EntryRelease,
		UserID:         reservation.UserID,
		Currency:       reservation.Currency,
		AvailableDelta: remaining,
		FrozenDelta:    -remaining,
		CreatedAt:      createdAt,
	})
}

func settleReservationTx(
	ctx context.Context,
	tx *sqlx.Tx,
	reference string,
	reservationID string,
	toUserID int64,
	amount account.Amount,
	createdAt int64,
) error {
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
}

func settleTradeTx(
	ctx context.Context,
	tx *sqlx.Tx,
	settlement account.TradeSettlement,
	createdAt int64,
) error {
	existing, err := getTradeSettlementForUpdate(ctx, tx, settlement.Reference)
	if err == nil {
		if existing.matches(settlement) {
			return nil
		}
		return account.ErrSettlementConflict
	}
	if !errors.Is(err, account.ErrSettlementNotFound) {
		return err
	}

	reservations, err := lockTradeReservations(
		ctx,
		tx,
		settlement.BuyerQuoteReservationID,
		settlement.SellerBaseReservationID,
	)
	if err != nil {
		return err
	}
	buyerQuoteReservation := reservations[settlement.BuyerQuoteReservationID]
	sellerBaseReservation := reservations[settlement.SellerBaseReservationID]
	if buyerQuoteReservation.UserID != settlement.BuyerUserID ||
		buyerQuoteReservation.Currency != settlement.QuoteCurrency ||
		buyerQuoteReservation.Remaining < int64(settlement.QuoteAmount) {
		return account.ErrReservationConflict
	}
	if sellerBaseReservation.UserID != settlement.SellerUserID ||
		sellerBaseReservation.Currency != settlement.BaseCurrency ||
		sellerBaseReservation.Remaining < int64(settlement.BaseAmount) {
		return account.ErrReservationConflict
	}

	keys := []assetKey{
		{userID: settlement.BuyerUserID, currency: settlement.QuoteCurrency},
		{userID: settlement.SellerUserID, currency: settlement.QuoteCurrency},
		{userID: settlement.SellerUserID, currency: settlement.BaseCurrency},
		{userID: settlement.BuyerUserID, currency: settlement.BaseCurrency},
	}
	balances, err := lockTradeBalances(ctx, tx, keys)
	if err != nil {
		return err
	}
	buyerQuote := balances[assetKey{userID: settlement.BuyerUserID, currency: settlement.QuoteCurrency}]
	sellerQuote := balances[assetKey{userID: settlement.SellerUserID, currency: settlement.QuoteCurrency}]
	sellerBase := balances[assetKey{userID: settlement.SellerUserID, currency: settlement.BaseCurrency}]
	buyerBase := balances[assetKey{userID: settlement.BuyerUserID, currency: settlement.BaseCurrency}]

	if settlement.BuyerUserID == settlement.SellerUserID {
		if buyerQuote.Frozen < settlement.QuoteAmount || sellerBase.Frozen < settlement.BaseAmount {
			return account.ErrInsufficientFrozen
		}
		if buyerQuote.Available > math.MaxInt64-settlement.QuoteAmount ||
			buyerBase.Available > math.MaxInt64-settlement.BaseAmount {
			return account.ErrAmountOverflow
		}
		buyerQuote.Frozen -= settlement.QuoteAmount
		buyerQuote.Available += settlement.QuoteAmount
		buyerQuote.UpdatedAt = createdAt
		sellerBase.Frozen -= settlement.BaseAmount
		sellerBase.Available += settlement.BaseAmount
		sellerBase.UpdatedAt = createdAt
		if err := updateBalance(ctx, tx, buyerQuote); err != nil {
			return err
		}
		if err := updateBalance(ctx, tx, sellerBase); err != nil {
			return err
		}
	} else {
		if buyerQuote.Frozen < settlement.QuoteAmount {
			return account.ErrInsufficientFrozen
		}
		if sellerBase.Frozen < settlement.BaseAmount {
			return account.ErrInsufficientFrozen
		}
		if sellerQuote.Available > math.MaxInt64-settlement.QuoteAmount ||
			buyerBase.Available > math.MaxInt64-settlement.BaseAmount {
			return account.ErrAmountOverflow
		}
		buyerQuote.Frozen -= settlement.QuoteAmount
		buyerQuote.UpdatedAt = createdAt
		sellerQuote.Available += settlement.QuoteAmount
		sellerQuote.UpdatedAt = createdAt
		sellerBase.Frozen -= settlement.BaseAmount
		sellerBase.UpdatedAt = createdAt
		buyerBase.Available += settlement.BaseAmount
		buyerBase.UpdatedAt = createdAt
		for _, current := range []account.BalanceSnapshot{
			buyerQuote,
			sellerQuote,
			sellerBase,
			buyerBase,
		} {
			if err := updateBalance(ctx, tx, current); err != nil {
				return err
			}
		}
	}

	if _, err := tx.ExecContext(ctx,
		`UPDATE account_reservations SET remaining = remaining - ?, updated_at = ? WHERE reservation_id = ?`,
		settlement.QuoteAmount, createdAt, settlement.BuyerQuoteReservationID,
	); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE account_reservations SET remaining = remaining - ?, updated_at = ? WHERE reservation_id = ?`,
		settlement.BaseAmount, createdAt, settlement.SellerBaseReservationID,
	); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM account_reservations
		 WHERE reservation_id IN (?, ?) AND remaining = 0`,
		settlement.BuyerQuoteReservationID,
		settlement.SellerBaseReservationID,
	); err != nil {
		return err
	}

	const insertTradeSettlement = `
		INSERT INTO trade_settlements (
			reference, buyer_user_id, seller_user_id,
			buyer_quote_reservation_id, seller_base_reservation_id,
			base_currency, quote_currency, base_amount, quote_amount, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
	if _, err := tx.ExecContext(ctx, insertTradeSettlement,
		settlement.Reference,
		settlement.BuyerUserID,
		settlement.SellerUserID,
		settlement.BuyerQuoteReservationID,
		settlement.SellerBaseReservationID,
		settlement.BaseCurrency,
		settlement.QuoteCurrency,
		settlement.BaseAmount,
		settlement.QuoteAmount,
		createdAt,
	); err != nil {
		return err
	}

	entries := []account.LedgerEntry{
		{
			Reference:     settlement.Reference,
			ReservationID: settlement.BuyerQuoteReservationID,
			Kind:          account.EntrySettlementDebit,
			UserID:        settlement.BuyerUserID,
			Currency:      settlement.QuoteCurrency,
			FrozenDelta:   -settlement.QuoteAmount,
		},
		{
			Reference:      settlement.Reference,
			ReservationID:  settlement.BuyerQuoteReservationID,
			Kind:           account.EntrySettlementCredit,
			UserID:         settlement.SellerUserID,
			Currency:       settlement.QuoteCurrency,
			AvailableDelta: settlement.QuoteAmount,
		},
		{
			Reference:     settlement.Reference,
			ReservationID: settlement.SellerBaseReservationID,
			Kind:          account.EntrySettlementDebit,
			UserID:        settlement.SellerUserID,
			Currency:      settlement.BaseCurrency,
			FrozenDelta:   -settlement.BaseAmount,
		},
		{
			Reference:      settlement.Reference,
			ReservationID:  settlement.SellerBaseReservationID,
			Kind:           account.EntrySettlementCredit,
			UserID:         settlement.BuyerUserID,
			Currency:       settlement.BaseCurrency,
			AvailableDelta: settlement.BaseAmount,
		},
	}
	for _, entry := range entries {
		entry.CreatedAt = createdAt
		if err := insertLedgerEntry(ctx, tx, entry); err != nil {
			return err
		}
	}
	return nil
}

func ledger(ctx context.Context, queryer accountQuerier) ([]account.LedgerEntry, error) {
	const query = `
		SELECT id, reference, reservation_id, kind, user_id, currency,
		       available_delta, frozen_delta, created_at
		FROM ledger_entries
		ORDER BY id`
	var rows []ledgerRow
	if err := queryer.SelectContext(ctx, &rows, query); err != nil {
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

func (r balanceRow) balance() account.BalanceSnapshot {
	return account.BalanceSnapshot{
		UserID:    r.UserID,
		Currency:  r.Currency,
		Available: account.Amount(r.Available),
		Frozen:    account.Amount(r.Frozen),
		UpdatedAt: r.UpdatedAt,
	}
}

func lockReservationsByIDs(
	ctx context.Context,
	tx *sqlx.Tx,
	reservationIDs []string,
) (map[string]reservationRow, error) {
	reservations := make(map[string]reservationRow, len(reservationIDs))
	sortedIDs := uniqueSortedStrings(reservationIDs)
	if len(sortedIDs) == 0 {
		return reservations, nil
	}

	query := fmt.Sprintf(`
		SELECT reservation_id, user_id, currency, amount, remaining
		FROM account_reservations
		WHERE reservation_id IN (%s)
		FOR UPDATE`,
		placeholderList(len(sortedIDs)),
	)
	args := stringsToAny(sortedIDs)
	var rows []reservationRow
	if err := tx.SelectContext(ctx, &rows, query, args...); err != nil {
		return nil, fmt.Errorf("lock account reservations: %w", err)
	}
	for _, row := range rows {
		reservations[row.ReservationID] = row
	}
	return reservations, nil
}

func lockAssetBalancesByKeys(
	ctx context.Context,
	tx *sqlx.Tx,
	keys []assetKey,
) (map[assetKey]account.BalanceSnapshot, error) {
	sortedKeys := uniqueSortedAssetKeys(keys)
	balances := make(map[assetKey]account.BalanceSnapshot, len(sortedKeys))
	if len(sortedKeys) == 0 {
		return balances, nil
	}

	predicates := make([]string, len(sortedKeys))
	args := make([]any, 0, len(sortedKeys)*2)
	for i, key := range sortedKeys {
		predicates[i] = "(?, ?)"
		args = append(args, key.userID, key.currency)
	}
	query := fmt.Sprintf(`
		SELECT user_id, currency, available, frozen, updated_at
		FROM user_assets
		WHERE (user_id, currency) IN (%s)
		FOR UPDATE`,
		strings.Join(predicates, ", "),
	)
	var rows []balanceRow
	if err := tx.SelectContext(ctx, &rows, query, args...); err != nil {
		return nil, fmt.Errorf("lock account balances: %w", err)
	}
	for _, row := range rows {
		key := assetKey{userID: row.UserID, currency: row.Currency}
		balances[key] = row.balance()
	}
	return balances, nil
}

func updateModifiedBalances(
	ctx context.Context,
	tx *sqlx.Tx,
	balances map[assetKey]account.BalanceSnapshot,
	modified map[assetKey]struct{},
) error {
	keys := make([]assetKey, 0, len(modified))
	for key := range modified {
		keys = append(keys, key)
	}
	for _, key := range uniqueSortedAssetKeys(keys) {
		if err := updateBalance(ctx, tx, balances[key]); err != nil {
			return err
		}
	}
	return nil
}

func insertReservationRows(
	ctx context.Context,
	tx *sqlx.Tx,
	reservations []account.ReservationRequest,
	createdAt int64,
) error {
	if len(reservations) == 0 {
		return nil
	}
	values := make([]string, len(reservations))
	args := make([]any, 0, len(reservations)*7)
	for i, request := range reservations {
		values[i] = "(?, ?, ?, ?, ?, ?, ?)"
		args = append(
			args,
			request.ReservationID,
			request.UserID,
			request.Currency,
			request.Amount,
			request.Amount,
			createdAt,
			createdAt,
		)
	}
	query := fmt.Sprintf(`
		INSERT INTO account_reservations (
			reservation_id, user_id, currency, amount, remaining, created_at, updated_at
		) VALUES %s`,
		strings.Join(values, ", "),
	)
	if _, err := tx.ExecContext(ctx, query, args...); err != nil {
		return fmt.Errorf("insert account reservations: %w", err)
	}
	return nil
}

func deleteReservationRows(
	ctx context.Context,
	tx *sqlx.Tx,
	reservationIDs []string,
) error {
	if len(reservationIDs) == 0 {
		return nil
	}
	query := fmt.Sprintf(
		`DELETE FROM account_reservations WHERE reservation_id IN (%s)`,
		placeholderList(len(reservationIDs)),
	)
	if _, err := tx.ExecContext(ctx, query, stringsToAny(reservationIDs)...); err != nil {
		return fmt.Errorf("delete account reservations: %w", err)
	}
	return nil
}

func insertLedgerEntries(
	ctx context.Context,
	tx *sqlx.Tx,
	entries []account.LedgerEntry,
) error {
	if len(entries) == 0 {
		return nil
	}
	values := make([]string, len(entries))
	args := make([]any, 0, len(entries)*8)
	for i, entry := range entries {
		values[i] = "(?, ?, ?, ?, ?, ?, ?, ?)"
		args = append(
			args,
			entry.Reference,
			entry.ReservationID,
			entry.Kind,
			entry.UserID,
			entry.Currency,
			entry.AvailableDelta,
			entry.FrozenDelta,
			entry.CreatedAt,
		)
	}
	query := fmt.Sprintf(`
		INSERT INTO ledger_entries (
			reference, reservation_id, kind, user_id, currency,
			available_delta, frozen_delta, created_at
		) VALUES %s`,
		strings.Join(values, ", "),
	)
	if _, err := tx.ExecContext(ctx, query, args...); err != nil {
		return fmt.Errorf("insert ledger entries: %w", err)
	}
	return nil
}

func reservationMatchesRequest(reservation reservationRow, request account.ReservationRequest) bool {
	return reservation.UserID == request.UserID &&
		reservation.Currency == request.Currency &&
		reservation.Amount == int64(request.Amount)
}

func reservationRequestMatches(
	left account.ReservationRequest,
	right account.ReservationRequest,
) bool {
	return left.UserID == right.UserID &&
		left.Currency == right.Currency &&
		left.Amount == right.Amount
}

func uniqueSortedStrings(values []string) []string {
	seen := make(map[string]struct{}, len(values))
	result := make([]string, 0, len(values))
	for _, value := range values {
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		result = append(result, value)
	}
	sort.Strings(result)
	return result
}

func uniqueSortedAssetKeys(keys []assetKey) []assetKey {
	seen := make(map[assetKey]struct{}, len(keys))
	result := make([]assetKey, 0, len(keys))
	for _, key := range keys {
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		result = append(result, key)
	}
	sort.Slice(result, func(i, j int) bool {
		if result[i].userID == result[j].userID {
			return result[i].currency < result[j].currency
		}
		return result[i].userID < result[j].userID
	})
	return result
}

func placeholderList(count int) string {
	return strings.TrimSuffix(strings.Repeat("?,", count), ",")
}

func stringsToAny(values []string) []any {
	args := make([]any, len(values))
	for i, value := range values {
		args[i] = value
	}
	return args
}

func getBalanceForUpdate(ctx context.Context, tx *sqlx.Tx, userID int64, currency string) (account.BalanceSnapshot, error) {
	const query = `
		SELECT user_id, currency, available, frozen, updated_at
		FROM user_assets
		WHERE user_id = ? AND currency = ?
		FOR UPDATE`
	var row balanceRow
	if err := tx.GetContext(ctx, &row, query, userID, currency); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return account.BalanceSnapshot{}, account.ErrAccountNotFound
		}
		return account.BalanceSnapshot{}, err
	}
	return row.balance(), nil
}

func getReservationForUpdate(ctx context.Context, tx *sqlx.Tx, reservationID string) (reservationRow, error) {
	const query = `
		SELECT reservation_id, user_id, currency, amount, remaining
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

func updateBalance(ctx context.Context, tx *sqlx.Tx, balance account.BalanceSnapshot) error {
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

func getAccountOperationForUpdate(
	ctx context.Context,
	tx *sqlx.Tx,
	reference string,
) (accountOperationRow, error) {
	const query = `
		SELECT operation_id, kind, reservation_id, user_id, currency, amount
		FROM account_operations
		WHERE operation_id = ?
		FOR UPDATE`
	var row accountOperationRow
	if err := tx.GetContext(ctx, &row, query, reference); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return accountOperationRow{}, account.ErrOperationNotFound
		}
		return accountOperationRow{}, err
	}
	return row, nil
}

func insertAccountOperation(
	ctx context.Context,
	tx *sqlx.Tx,
	operation accountOperationRow,
	createdAt int64,
) error {
	const query = `
		INSERT INTO account_operations (
			operation_id, kind, reservation_id, user_id, currency, amount, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?)`
	if _, err := tx.ExecContext(ctx, query,
		operation.OperationID,
		operation.Kind,
		operation.ReservationID,
		operation.UserID,
		operation.Currency,
		operation.Amount,
		createdAt,
	); err != nil {
		if isDuplicateEntry(err) {
			return account.ErrOperationConflict
		}
		return fmt.Errorf("insert account operation: %w", err)
	}
	return nil
}

func idempotentAccountOperation(
	ctx context.Context,
	tx *sqlx.Tx,
	reference string,
	kind string,
	reservationID string,
) error {
	existing, err := getAccountOperationForUpdate(ctx, tx, reference)
	if err != nil {
		return err
	}
	if existing.Kind == kind && existing.ReservationID == reservationID {
		return nil
	}
	return account.ErrOperationConflict
}

func (r accountOperationRow) matches(
	kind string,
	reservationID string,
	userID int64,
	currency string,
	amount int64,
) bool {
	return r.Kind == kind &&
		r.ReservationID == reservationID &&
		r.UserID == userID &&
		r.Currency == currency &&
		r.Amount == amount
}

func lockSettlementBalances(ctx context.Context, tx *sqlx.Tx, reservation reservationRow, toUserID int64) (account.BalanceSnapshot, account.BalanceSnapshot, error) {
	if reservation.UserID == toUserID {
		balance, err := getBalanceForUpdate(ctx, tx, toUserID, reservation.Currency)
		return balance, balance, err
	}

	var fromBalance account.BalanceSnapshot
	var toBalance account.BalanceSnapshot
	var err error
	if reservation.UserID < toUserID {
		fromBalance, err = getBalanceForUpdate(ctx, tx, reservation.UserID, reservation.Currency)
		if err != nil {
			return account.BalanceSnapshot{}, account.BalanceSnapshot{}, err
		}
		toBalance, err = getBalanceForUpdate(ctx, tx, toUserID, reservation.Currency)
	} else {
		toBalance, err = getBalanceForUpdate(ctx, tx, toUserID, reservation.Currency)
		if err != nil {
			return account.BalanceSnapshot{}, account.BalanceSnapshot{}, err
		}
		fromBalance, err = getBalanceForUpdate(ctx, tx, reservation.UserID, reservation.Currency)
	}
	return fromBalance, toBalance, err
}

func getTradeSettlementForUpdate(ctx context.Context, tx *sqlx.Tx, reference string) (tradeSettlementRow, error) {
	const query = `
		SELECT reference, buyer_user_id, seller_user_id,
		       buyer_quote_reservation_id, seller_base_reservation_id,
		       base_currency, quote_currency, base_amount, quote_amount
		FROM trade_settlements
		WHERE reference = ?
		FOR UPDATE`
	var row tradeSettlementRow
	if err := tx.GetContext(ctx, &row, query, reference); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return tradeSettlementRow{}, account.ErrSettlementNotFound
		}
		return tradeSettlementRow{}, err
	}
	return row, nil
}

func lockTradeReservations(ctx context.Context, tx *sqlx.Tx, reservationIDs ...string) (map[string]reservationRow, error) {
	sortedIDs := append([]string(nil), reservationIDs...)
	sort.Strings(sortedIDs)
	reservations := make(map[string]reservationRow, len(sortedIDs))
	for _, reservationID := range sortedIDs {
		if _, ok := reservations[reservationID]; ok {
			continue
		}
		reservation, err := getReservationForUpdate(ctx, tx, reservationID)
		if err != nil {
			return nil, err
		}
		reservations[reservationID] = reservation
	}
	return reservations, nil
}

func lockTradeBalances(ctx context.Context, tx *sqlx.Tx, keys []assetKey) (map[assetKey]account.BalanceSnapshot, error) {
	sortedKeys := append([]assetKey(nil), keys...)
	sort.Slice(sortedKeys, func(i, j int) bool {
		if sortedKeys[i].userID == sortedKeys[j].userID {
			return sortedKeys[i].currency < sortedKeys[j].currency
		}
		return sortedKeys[i].userID < sortedKeys[j].userID
	})

	balances := make(map[assetKey]account.BalanceSnapshot, len(sortedKeys))
	for _, key := range sortedKeys {
		if _, ok := balances[key]; ok {
			continue
		}
		balance, err := getBalanceForUpdate(ctx, tx, key.userID, key.currency)
		if err != nil {
			return nil, err
		}
		balances[key] = balance
	}
	return balances, nil
}

func (r tradeSettlementRow) matches(settlement account.TradeSettlement) bool {
	return r.BuyerUserID == settlement.BuyerUserID &&
		r.SellerUserID == settlement.SellerUserID &&
		r.BuyerQuoteReservationID == settlement.BuyerQuoteReservationID &&
		r.SellerBaseReservationID == settlement.SellerBaseReservationID &&
		r.BaseCurrency == settlement.BaseCurrency &&
		r.QuoteCurrency == settlement.QuoteCurrency &&
		r.BaseAmount == int64(settlement.BaseAmount) &&
		r.QuoteAmount == int64(settlement.QuoteAmount)
}
