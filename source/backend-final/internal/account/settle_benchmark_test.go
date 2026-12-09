package account

import (
	"context"
	"fmt"
	"testing"
)

func BenchmarkMemoryStoreSettleTrades(b *testing.B) {
	for _, reservations := range []int{0, 500_000} {
		b.Run(fmt.Sprintf("reservations-%d", reservations), func(b *testing.B) {
			store := NewMemoryStore(MemoryStoreOptions{KeepLedger: false})
			ctx := context.Background()
			for _, setup := range []struct {
				userID   int64
				currency string
			}{
				{userID: 7, currency: "USDT"},
				{userID: 7, currency: "ETH"},
				{userID: 8, currency: "USDT"},
				{userID: 8, currency: "ETH"},
			} {
				if _, err := store.EnsureAccount(ctx, setup.userID, setup.currency, 1); err != nil {
					b.Fatal(err)
				}
			}
			if _, err := store.CreditDeposit(ctx, "usdt", 7, "USDT", 1_000_000_000, 2); err != nil {
				b.Fatal(err)
			}
			if _, err := store.CreditDeposit(ctx, "eth", 8, "ETH", 1_000_000_000, 2); err != nil {
				b.Fatal(err)
			}
			for i := 0; i < reservations; i++ {
				if err := store.Reserve(
					ctx,
					fmt.Sprintf("unrelated-%d", i),
					7,
					"USDT",
					1,
					3,
				); err != nil {
					b.Fatal(err)
				}
			}

			settlement := TradeSettlement{
				BuyerUserID:             7,
				SellerUserID:            8,
				BuyerQuoteReservationID: "buy",
				SellerBaseReservationID: "sell",
				BaseCurrency:            "ETH",
				QuoteCurrency:           "USDT",
				BaseAmount:              1,
				QuoteAmount:             10,
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := store.Reserve(ctx, "buy", 7, "USDT", 10, 4); err != nil {
					b.Fatal(err)
				}
				if err := store.Reserve(ctx, "sell", 8, "ETH", 1, 4); err != nil {
					b.Fatal(err)
				}
				settlement.Reference = fmt.Sprintf("trade-%d", i)
				if err := store.SettleTrades(ctx, []TradeSettlement{settlement}, 5); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
