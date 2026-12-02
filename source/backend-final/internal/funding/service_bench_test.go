package funding

import (
	"context"
	"strconv"
	"testing"
)

func BenchmarkDepositCompleted(b *testing.B) {
	service, _, _ := newFundingTestService(b)
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		_, err := service.Deposit(context.Background(), DepositInput{
			UserID:         1,
			Currency:       "USDT",
			Amount:         1,
			IdempotencyKey: "benchmark-" + strconv.Itoa(i),
		})
		if err != nil {
			b.Fatal(err)
		}
	}
}
