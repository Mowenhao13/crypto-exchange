//go:build integration

package mysqlstorage_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
	mysqlstorage "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/storage/mysql"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/trade"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/user"
	"github.com/jmoiron/sqlx"
)

const integrationSuiteLock = "crypto_exchange_mysql_integration_suite"

func TestMain(m *testing.M) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute+30*time.Second)
	defer cancel()

	db, err := mysqlstorage.OpenMigrationFromEnv(ctx)
	if err != nil {
		fmt.Fprintf(os.Stderr, "open integration lock database: %v\n", err)
		os.Exit(1)
	}
	holder, err := db.Conn(ctx)
	if err != nil {
		_ = db.Close()
		fmt.Fprintf(os.Stderr, "reserve integration lock connection: %v\n", err)
		os.Exit(1)
	}

	var acquired sql.NullInt64
	if err := holder.QueryRowContext(
		ctx,
		`SELECT GET_LOCK(?, 300)`,
		integrationSuiteLock,
	).Scan(&acquired); err != nil || !acquired.Valid || acquired.Int64 != 1 {
		_ = holder.Close()
		_ = db.Close()
		fmt.Fprintf(os.Stderr, "acquire integration suite lock: acquired=%v err=%v\n", acquired, err)
		os.Exit(1)
	}

	exitCode := m.Run()

	releaseCtx, releaseCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer releaseCancel()
	if _, err := holder.ExecContext(releaseCtx, `SELECT RELEASE_LOCK(?)`, integrationSuiteLock); err != nil {
		fmt.Fprintf(os.Stderr, "release integration suite lock: %v\n", err)
	}
	_ = holder.Close()
	_ = db.Close()
	os.Exit(exitCode)
}

func TestUserAndAccountDAOs(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	db := openIntegrationDB(t, ctx)
	resetDatabase(t, db)

	users := user.NewService(mysqlstorage.NewUserDAO(db))
	accounts := account.NewService(mysqlstorage.NewAccountDAO(db))

	buyer, err := users.Register(ctx, user.CreateInput{
		Username: "integration_buyer",
		Email:    "integration-buyer@example.com",
		Password: "correct-horse",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := users.SetStatus(ctx, buyer.ID, user.StatusActive); err != nil {
		t.Fatalf("idempotent status update failed: %v", err)
	}
	seller, err := users.Register(ctx, user.CreateInput{
		Username: "integration_seller",
		Email:    "integration-seller@example.com",
		Password: "correct-horse",
	})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := accounts.EnsureAccount(ctx, buyer.ID, "usdt"); err != nil {
		t.Fatal(err)
	}
	if _, err := accounts.EnsureAccount(ctx, seller.ID, "usdt"); err != nil {
		t.Fatal(err)
	}
	if _, err := accounts.Deposit(ctx, buyer.ID, "usdt", 1_000); err != nil {
		t.Fatal(err)
	}
	if err := accounts.Reserve(ctx, "order-integration-1", buyer.ID, "usdt", 400); err != nil {
		t.Fatal(err)
	}
	if err := accounts.SettleReservation(ctx, "trade-integration-1", "order-integration-1", seller.ID, 250); err != nil {
		t.Fatal(err)
	}
	if err := accounts.SettleReservation(ctx, "trade-integration-1", "order-integration-1", seller.ID, 250); err != nil {
		t.Fatalf("idempotent settlement failed: %v", err)
	}

	buyerBalance, err := accounts.Balance(ctx, buyer.ID, "usdt")
	if err != nil {
		t.Fatal(err)
	}
	if buyerBalance.Available != 600 || buyerBalance.Frozen != 150 {
		t.Fatalf("unexpected buyer balance: %+v", buyerBalance)
	}
	sellerBalance, err := accounts.Balance(ctx, seller.ID, "usdt")
	if err != nil {
		t.Fatal(err)
	}
	if sellerBalance.Available != 250 || sellerBalance.Frozen != 0 {
		t.Fatalf("unexpected seller balance: %+v", sellerBalance)
	}

	entries, err := accounts.Ledger(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 4 {
		t.Fatalf("unexpected ledger entry count: %d", len(entries))
	}
}

func TestDemoWalletsCanOwnPersistentAccounts(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	db := openIntegrationDB(t, ctx)
	resetDatabase(t, db)
	accounts := account.NewService(mysqlstorage.NewAccountDAO(db))

	for _, userID := range []int64{7, 8, 666} {
		for _, currency := range []string{"eth", "usdt"} {
			if _, err := accounts.EnsureAccount(ctx, userID, currency); err != nil {
				t.Fatalf("ensure demo account user=%d currency=%s: %v", userID, currency, err)
			}
		}
	}
}

func TestConcurrentReservationsNeverOverdrawInMySQL(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db := openIntegrationDB(t, ctx)
	resetDatabase(t, db)

	users := user.NewService(mysqlstorage.NewUserDAO(db))
	accounts := account.NewService(mysqlstorage.NewAccountDAO(db))
	trader, err := users.Register(ctx, user.CreateInput{
		Username: "concurrent_trader",
		Email:    "concurrent-trader@example.com",
		Password: "correct-horse",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := accounts.EnsureAccount(ctx, trader.ID, "usdt"); err != nil {
		t.Fatal(err)
	}
	if _, err := accounts.Deposit(ctx, trader.ID, "usdt", 25); err != nil {
		t.Fatal(err)
	}

	const workers = 50
	var (
		wg      sync.WaitGroup
		success int64
	)
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func(id int) {
			defer wg.Done()
			err := accounts.Reserve(ctx, fmt.Sprintf("concurrent-%d", id), trader.ID, "usdt", 1)
			if err == nil {
				atomic.AddInt64(&success, 1)
				return
			}
			if !errors.Is(err, account.ErrInsufficientFunds) {
				t.Errorf("reservation %d failed: %v", id, err)
			}
		}(i)
	}
	wg.Wait()

	if success != 25 {
		t.Fatalf("expected 25 successful reservations, got %d", success)
	}
	balance, err := accounts.Balance(ctx, trader.ID, "usdt")
	if err != nil {
		t.Fatal(err)
	}
	if balance.Available != 0 || balance.Frozen != 25 {
		t.Fatalf("unexpected balance: %+v", balance)
	}
}

func TestSettleTradeIsAtomicAndIdempotentInMySQL(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	db := openIntegrationDB(t, ctx)
	resetDatabase(t, db)

	users := user.NewService(mysqlstorage.NewUserDAO(db))
	accounts := account.NewService(mysqlstorage.NewAccountDAO(db))
	buyer, err := users.Register(ctx, user.CreateInput{
		Username: "settlement_buyer",
		Email:    "settlement-buyer@example.com",
		Password: "correct-horse",
	})
	if err != nil {
		t.Fatal(err)
	}
	seller, err := users.Register(ctx, user.CreateInput{
		Username: "settlement_seller",
		Email:    "settlement-seller@example.com",
		Password: "correct-horse",
	})
	if err != nil {
		t.Fatal(err)
	}

	for _, accountSpec := range []struct {
		userID   int64
		currency string
		deposit  account.Amount
	}{
		{userID: buyer.ID, currency: "usdt", deposit: 1_000},
		{userID: buyer.ID, currency: "eth"},
		{userID: seller.ID, currency: "usdt"},
		{userID: seller.ID, currency: "eth", deposit: 10},
	} {
		if _, err := accounts.EnsureAccount(ctx, accountSpec.userID, accountSpec.currency); err != nil {
			t.Fatal(err)
		}
		if accountSpec.deposit == 0 {
			continue
		}
		if _, err := accounts.Deposit(ctx, accountSpec.userID, accountSpec.currency, accountSpec.deposit); err != nil {
			t.Fatal(err)
		}
	}
	if err := accounts.Reserve(ctx, "buy-order", buyer.ID, "usdt", 400); err != nil {
		t.Fatal(err)
	}
	if err := accounts.Reserve(ctx, "sell-order", seller.ID, "eth", 5); err != nil {
		t.Fatal(err)
	}

	settlement := account.TradeSettlement{
		Reference:               "trade-mysql-1",
		BuyerUserID:             buyer.ID,
		SellerUserID:            seller.ID,
		BuyerQuoteReservationID: "buy-order",
		SellerBaseReservationID: "sell-order",
		BaseCurrency:            "eth",
		QuoteCurrency:           "usdt",
		BaseAmount:              2,
		QuoteAmount:             250,
	}
	if err := accounts.SettleTrade(ctx, settlement); err != nil {
		t.Fatal(err)
	}
	if err := accounts.SettleTrade(ctx, settlement); err != nil {
		t.Fatalf("idempotent trade settlement failed: %v", err)
	}

	buyerQuote, err := accounts.Balance(ctx, buyer.ID, "usdt")
	if err != nil {
		t.Fatal(err)
	}
	buyerBase, err := accounts.Balance(ctx, buyer.ID, "eth")
	if err != nil {
		t.Fatal(err)
	}
	sellerQuote, err := accounts.Balance(ctx, seller.ID, "usdt")
	if err != nil {
		t.Fatal(err)
	}
	sellerBase, err := accounts.Balance(ctx, seller.ID, "eth")
	if err != nil {
		t.Fatal(err)
	}
	if buyerQuote.Available != 600 || buyerQuote.Frozen != 150 {
		t.Fatalf("unexpected buyer quote balance: %+v", buyerQuote)
	}
	if buyerBase.Available != 2 || buyerBase.Frozen != 0 {
		t.Fatalf("unexpected buyer base balance: %+v", buyerBase)
	}
	if sellerQuote.Available != 250 || sellerQuote.Frozen != 0 {
		t.Fatalf("unexpected seller quote balance: %+v", sellerQuote)
	}
	if sellerBase.Available != 5 || sellerBase.Frozen != 3 {
		t.Fatalf("unexpected seller base balance: %+v", sellerBase)
	}

	var settlementCount int
	if err := db.GetContext(ctx, &settlementCount,
		`SELECT COUNT(*) FROM trade_settlements WHERE reference = ?`, settlement.Reference,
	); err != nil {
		t.Fatal(err)
	}
	if settlementCount != 1 {
		t.Fatalf("expected one trade settlement row, got %d", settlementCount)
	}
	entries, err := accounts.Ledger(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 8 {
		t.Fatalf("unexpected ledger entry count: %d", len(entries))
	}
}

func TestUserTradesSchemaSupportsOrderLookupAndReservesFeeFields(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	db := openIntegrationDB(t, ctx)
	resetDatabase(t, db)
	t.Cleanup(func() {
		_, _ = db.ExecContext(context.Background(), `DELETE FROM user_trades WHERE trade_id = 9001`)
	})

	const insertUserTrades = `
		INSERT INTO user_trades (
			user_id,
			trade_id,
			order_id,
			symbol,
			side,
			role,
			price,
			qty,
			quote_qty,
			price_ticks,
			qty_lots,
			quote_units,
			price_scale,
			qty_scale,
			quote_scale,
			scale_version,
			created_at
		) VALUES
			(7, 9001, 8001, 'BTCUSDT', 'BUY', 'TAKER',
			 100000.125, 0.5, 50000.0625,
			 10000012500000, 50000000, 50000062500, 8, 8, 6, 1,
			 1764547200000000),
			(8, 9001, 8002, 'BTCUSDT', 'SELL', 'MAKER',
			 100000.125, 0.5, 50000.0625,
			 10000012500000, 50000000, 50000062500, 8, 8, 6, 1,
			 1764547200000000)`
	if _, err := db.ExecContext(ctx, insertUserTrades); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, insertUserTrades+" ON DUPLICATE KEY UPDATE id = id"); err != nil {
		t.Fatalf("idempotent insert failed: %v", err)
	}

	type userTradeRow struct {
		ID           uint64 `db:"id"`
		UserID       int64  `db:"user_id"`
		TradeID      uint64 `db:"trade_id"`
		OrderID      uint64 `db:"order_id"`
		Symbol       string `db:"symbol"`
		Side         string `db:"side"`
		Role         string `db:"role"`
		Price        string `db:"price"`
		Qty          string `db:"qty"`
		QuoteQty     string `db:"quote_qty"`
		PriceTicks   int64  `db:"price_ticks"`
		QtyLots      int64  `db:"qty_lots"`
		QuoteUnits   string `db:"quote_units"`
		PriceScale   uint8  `db:"price_scale"`
		QtyScale     uint8  `db:"qty_scale"`
		QuoteScale   uint8  `db:"quote_scale"`
		ScaleVersion uint32 `db:"scale_version"`
		Fee          string `db:"fee"`
		FeeAsset     string `db:"fee_asset"`
		CreatedAt    int64  `db:"created_at"`
	}
	var rows []userTradeRow
	if err := db.SelectContext(ctx, &rows, `
		SELECT
			id,
			user_id,
			trade_id,
			order_id,
			symbol,
			side,
			role,
			price,
			qty,
			quote_qty,
			price_ticks,
			qty_lots,
			quote_units,
			price_scale,
			qty_scale,
			quote_scale,
			scale_version,
			fee,
			fee_asset,
			created_at
		FROM user_trades
		WHERE user_id = ? AND order_id = ?
		ORDER BY id`,
		7,
		8001,
	); err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 {
		t.Fatalf("expected one user trade, got %d", len(rows))
	}
	row := rows[0]
	if row.TradeID != 9001 || row.Side != "BUY" || row.Role != "TAKER" {
		t.Fatalf("unexpected trade identity: %+v", row)
	}
	if row.PriceTicks != 10_000_012_500_000 ||
		row.QtyLots != 50_000_000 ||
		row.PriceScale != 8 ||
		row.QtyScale != 8 ||
		row.QuoteScale != 6 ||
		row.ScaleVersion != 1 {
		t.Fatalf("unexpected fixed-point columns: %+v", row)
	}
	if row.Fee != "0.000000000000000000" || row.FeeAsset != "" {
		t.Fatalf("fee fields were not initialized for zero-fee mode: %+v", row)
	}

	var plan string
	if err := db.GetContext(ctx, &plan, `
		EXPLAIN FORMAT=JSON
		SELECT id
		FROM user_trades
		WHERE user_id = 7 AND order_id = 8001
		ORDER BY id`); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(plan, "idx_user_trades_user_order") {
		t.Fatalf("order lookup did not use user/order index:\n%s", plan)
	}
}

func TestUserTradeHandlerIsIdempotentAcrossKafkaRedelivery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	db := openIntegrationDB(t, ctx)
	resetDatabase(t, db)
	t.Cleanup(func() {
		_, _ = db.ExecContext(context.Background(), `DELETE FROM user_trades WHERE trade_id = 9101`)
	})

	writer, err := mysqlstorage.NewShardedTradeDAO(db)
	if err != nil {
		t.Fatal(err)
	}
	handler, err := trade.NewUserTradeHandler(writer)
	if err != nil {
		t.Fatal(err)
	}
	event := trade.Event{
		Version:       trade.EventVersion,
		TradeID:       9101,
		Symbol:        "BTCUSDT",
		Price:         "100000.12500000",
		Qty:           "0.50000000",
		QuoteQty:      "50000.06250000",
		PriceTicks:    "10000012500000",
		QtyLots:       "50000000",
		QuoteUnits:    "50000062500",
		PriceScale:    8,
		QtyScale:      8,
		QuoteScale:    6,
		ScaleVersion:  1,
		MakerUserID:   7,
		MakerOrderID:  8001,
		TakerUserID:   8,
		TakerOrderID:  8002,
		AggressorSide: trade.SideBuy,
		CreatedAt:     1_764_547_200_000_000,
	}
	for i := 0; i < 2; i++ {
		if err := handler.HandleBatch(ctx, []trade.Event{event}); err != nil {
			t.Fatalf("delivery %d: %v", i+1, err)
		}
	}
	if err := handler.HandleBatch(ctx, []trade.Event{event, event}); err != nil {
		t.Fatalf("duplicate batch: %v", err)
	}
	conflicting := event
	conflicting.Price = "100001.00000000"
	conflicting.QuoteQty = "50000.500000"
	conflicting.PriceTicks = "10000100000000"
	conflicting.QuoteUnits = "50000500000"
	if err := handler.HandleBatch(ctx, []trade.Event{conflicting}); !errors.Is(err, trade.ErrIdempotencyConflict) {
		t.Fatalf("conflicting delivery error = %v", err)
	}

	type row struct {
		UserID  int64      `db:"user_id"`
		OrderID uint64     `db:"order_id"`
		Role    trade.Role `db:"role"`
		Fee     string     `db:"fee"`
	}
	var rows []row
	if err := db.SelectContext(ctx, &rows, `
		SELECT user_id, order_id, role, fee
		FROM user_trades
		WHERE trade_id = ?
		ORDER BY role DESC`,
		event.TradeID,
	); err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 {
		t.Fatalf("rows = %d, want 2", len(rows))
	}
	if rows[0].Role != trade.RoleTaker || rows[1].Role != trade.RoleMaker {
		t.Fatalf("unexpected roles: %+v", rows)
	}
	for _, row := range rows {
		if row.Fee != "0.000000000000000000" {
			t.Fatalf("fee = %s", row.Fee)
		}
	}

	counts, err := writer.TradeRoleCounts(ctx, []uint64{event.TradeID, 999999})
	if err != nil {
		t.Fatal(err)
	}
	complete := counts[event.TradeID]
	if complete.Total != 2 || complete.Maker != 1 || complete.Taker != 1 {
		t.Fatalf("unexpected role counts: %+v", complete)
	}
}

func openIntegrationDB(t testing.TB, ctx context.Context) *sqlx.DB {
	t.Helper()
	db, err := mysqlstorage.OpenMigrationFromEnv(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := mysqlstorage.Migrate(ctx, db); err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = db.Close()
	})
	return db
}

func resetDatabase(t testing.TB, db *sqlx.DB) {
	t.Helper()
	ctx := context.Background()
	conn, err := db.Connx(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, `SET FOREIGN_KEY_CHECKS = 0`); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_, _ = conn.ExecContext(ctx, `SET FOREIGN_KEY_CHECKS = 1`)
	}()
	for _, table := range []string{
		"user_trades",
		"funding_request_events",
		"funding_requests",
		"ledger_entries",
		"trade_settlements",
		"account_settlements",
		"account_reservations",
		"account_operations",
		"user_assets",
		"api_keys",
		"users",
	} {
		if _, err := conn.ExecContext(ctx, `TRUNCATE TABLE `+table); err != nil {
			t.Fatalf("truncate %s: %v", table, err)
		}
	}
	if _, err := conn.ExecContext(ctx, `SET FOREIGN_KEY_CHECKS = 1`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `
		INSERT INTO users (user_id, username, email, password_hash, status, created_at)
		VALUES
			(7, 'demo_7', 'demo-7@local.invalid', '!', 1, 0),
			(8, 'demo_8', 'demo-8@local.invalid', '!', 1, 0),
			(666, 'demo_666', 'demo-666@local.invalid', '!', 1, 0)
		ON DUPLICATE KEY UPDATE user_id = VALUES(user_id)`); err != nil {
		t.Fatalf("seed demo users: %v", err)
	}
	var userCount int
	if err := conn.GetContext(ctx, &userCount, `SELECT COUNT(*) FROM users`); err != nil {
		t.Fatalf("verify reset users: %v", err)
	}
	if userCount != 3 {
		t.Fatalf("reset users count = %d, want 3", userCount)
	}
}
