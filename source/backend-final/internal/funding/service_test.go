package funding

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/custody"
)

func TestDepositCompletesAndIsIdempotent(t *testing.T) {
	service, accounts, _ := newFundingTestService(t)

	request, err := service.Deposit(context.Background(), DepositInput{
		UserID:         1,
		Currency:       "usdt",
		Amount:         1_000,
		Network:        "mock",
		IdempotencyKey: "deposit-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if request.Status != StatusCompleted || request.Currency != "USDT" {
		t.Fatalf("unexpected deposit request: %+v", request)
	}

	repeated, err := service.Deposit(context.Background(), DepositInput{
		UserID:         1,
		Currency:       "USDT",
		Amount:         1_000,
		Network:        "MOCK",
		IdempotencyKey: "deposit-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if repeated.ID != request.ID {
		t.Fatalf("idempotent deposit changed request id: %s != %s", repeated.ID, request.ID)
	}
	balance := mustFundingBalance(t, accounts, 1, "USDT")
	if balance.Available != 1_000 {
		t.Fatalf("available balance = %d, want 1000", balance.Available)
	}

	events, err := service.Events(context.Background(), request.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 3 {
		t.Fatalf("event count = %d, want 3", len(events))
	}
	if events[0].FromStatus != StatusPending ||
		events[0].ToStatus != StatusProcessing ||
		events[2].ToStatus != StatusCompleted {
		t.Fatalf("unexpected transition events: %+v", events)
	}
}

func TestDepositCustodyFailureDoesNotCreditBalance(t *testing.T) {
	service, accounts, mock := newFundingTestService(t)
	mock.SetResult("fund_1", custody.Result{
		State:         custody.StateFailed,
		FailureReason: "provider rejected deposit",
	})

	request, err := service.Deposit(context.Background(), DepositInput{
		UserID:         1,
		Currency:       "USDT",
		Amount:         100,
		IdempotencyKey: "deposit-failed",
	})
	if err != nil {
		t.Fatal(err)
	}
	if request.Status != StatusFailed || request.FailureReason != "provider rejected deposit" {
		t.Fatalf("unexpected failed deposit: %+v", request)
	}
	balance := mustFundingBalance(t, accounts, 1, "USDT")
	if balance.Available != 0 {
		t.Fatalf("failed deposit credited balance: %+v", balance)
	}
}

func TestDepositAdapterErrorLeavesRequestPendingForRetry(t *testing.T) {
	accounts := account.NewService()
	mock := custody.NewMock()
	adapter := &failOnceAdapter{mock: mock}
	service, err := NewService(NewMemoryStore(), accounts, adapter)
	if err != nil {
		t.Fatal(err)
	}
	configureFundingTestService(service)

	request, err := service.Deposit(context.Background(), DepositInput{
		UserID:         1,
		Currency:       "USDT",
		Amount:         100,
		IdempotencyKey: "deposit-retry",
	})
	if !errors.Is(err, ErrCustodyUnavailable) {
		t.Fatalf("expected custody unavailable, got %v", err)
	}
	if request.Status != StatusPending {
		t.Fatalf("request status = %s, want PENDING", request.Status)
	}

	request, err = service.Process(context.Background(), "fund_1")
	if err != nil {
		t.Fatal(err)
	}
	if request.Status != StatusCompleted {
		t.Fatalf("request status = %s, want COMPLETED", request.Status)
	}
	balance := mustFundingBalance(t, accounts, 1, "USDT")
	if balance.Available != 100 {
		t.Fatalf("available balance = %d, want 100", balance.Available)
	}
}

func TestWithdrawalCompletesAndConsumesReservation(t *testing.T) {
	service, accounts, _ := newFundingTestService(t)
	seedFundingBalance(t, accounts, 1, "USDT", 1_000)

	request, err := service.Withdraw(context.Background(), WithdrawalInput{
		UserID:         1,
		Currency:       "USDT",
		Amount:         400,
		Network:        "MOCK",
		Destination:    "mock-wallet-1",
		IdempotencyKey: "withdrawal-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if request.Status != StatusCompleted {
		t.Fatalf("unexpected withdrawal request: %+v", request)
	}

	repeated, err := service.Withdraw(context.Background(), WithdrawalInput{
		UserID:         1,
		Currency:       "USDT",
		Amount:         400,
		Network:        "MOCK",
		Destination:    "mock-wallet-1",
		IdempotencyKey: "withdrawal-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if repeated.ID != request.ID {
		t.Fatalf("idempotent withdrawal changed request id: %s != %s", repeated.ID, request.ID)
	}

	balance := mustFundingBalance(t, accounts, 1, "USDT")
	if balance.Available != 600 || balance.Frozen != 0 {
		t.Fatalf("unexpected balance after withdrawal: %+v", balance)
	}
}

func TestWithdrawalCustodyFailureReleasesReservation(t *testing.T) {
	service, accounts, mock := newFundingTestService(t)
	seedFundingBalance(t, accounts, 1, "USDT", 1_000)
	mock.SetResult("fund_1", custody.Result{
		State:         custody.StateFailed,
		FailureReason: "provider rejected withdrawal",
	})

	request, err := service.Withdraw(context.Background(), WithdrawalInput{
		UserID:         1,
		Currency:       "USDT",
		Amount:         400,
		Destination:    "mock-wallet-1",
		IdempotencyKey: "withdrawal-failed",
	})
	if err != nil {
		t.Fatal(err)
	}
	if request.Status != StatusFailed {
		t.Fatalf("unexpected withdrawal request: %+v", request)
	}
	balance := mustFundingBalance(t, accounts, 1, "USDT")
	if balance.Available != 1_000 || balance.Frozen != 0 {
		t.Fatalf("failed withdrawal did not release funds: %+v", balance)
	}
}

func TestPendingWithdrawalResumesAfterProviderStatusChanges(t *testing.T) {
	service, accounts, mock := newFundingTestService(t)
	seedFundingBalance(t, accounts, 1, "USDT", 1_000)
	mock.SetResult("fund_1", custody.Result{State: custody.StatePending})

	request, err := service.Withdraw(context.Background(), WithdrawalInput{
		UserID:         1,
		Currency:       "USDT",
		Amount:         250,
		Destination:    "mock-wallet-1",
		IdempotencyKey: "withdrawal-pending",
	})
	if err != nil {
		t.Fatal(err)
	}
	if request.Status != StatusProcessing {
		t.Fatalf("status = %s, want PROCESSING", request.Status)
	}
	balance := mustFundingBalance(t, accounts, 1, "USDT")
	if balance.Available != 750 || balance.Frozen != 250 {
		t.Fatalf("pending withdrawal did not freeze funds: %+v", balance)
	}

	mock.SetResult(request.ID, custody.Result{State: custody.StateCompleted})
	request, err = service.Process(context.Background(), request.ID)
	if err != nil {
		t.Fatal(err)
	}
	if request.Status != StatusCompleted {
		t.Fatalf("status = %s, want COMPLETED", request.Status)
	}
	balance = mustFundingBalance(t, accounts, 1, "USDT")
	if balance.Available != 750 || balance.Frozen != 0 {
		t.Fatalf("completed withdrawal has wrong balance: %+v", balance)
	}
}

func TestProcessPendingResumesRequests(t *testing.T) {
	service, accounts, mock := newFundingTestService(t)
	mock.SetResult("fund_1", custody.Result{State: custody.StatePending})

	request, err := service.Deposit(context.Background(), DepositInput{
		UserID:         1,
		Currency:       "USDT",
		Amount:         100,
		IdempotencyKey: "deposit-pending",
	})
	if err != nil {
		t.Fatal(err)
	}
	if request.Status != StatusProcessing {
		t.Fatalf("request status = %s, want PROCESSING", request.Status)
	}

	report, err := service.ProcessPending(context.Background(), 10)
	if err != nil {
		t.Fatal(err)
	}
	if report.Processed != 1 {
		t.Fatalf("processed = %d, want 1", report.Processed)
	}

	mock.SetResult(request.ID, custody.Result{State: custody.StateCompleted})
	report, err = service.ProcessPending(context.Background(), 10)
	if err != nil {
		t.Fatal(err)
	}
	if report.Processed != 1 {
		t.Fatalf("processed = %d, want 1", report.Processed)
	}
	balance := mustFundingBalance(t, accounts, 1, "USDT")
	if balance.Available != 100 {
		t.Fatalf("available balance = %d, want 100", balance.Available)
	}
}

func TestWithdrawalRejectsInsufficientFunds(t *testing.T) {
	service, accounts, _ := newFundingTestService(t)
	seedFundingBalance(t, accounts, 1, "USDT", 100)

	request, err := service.Withdraw(context.Background(), WithdrawalInput{
		UserID:         1,
		Currency:       "USDT",
		Amount:         101,
		Destination:    "mock-wallet-1",
		IdempotencyKey: "withdrawal-too-large",
	})
	if !errors.Is(err, account.ErrInsufficientFunds) {
		t.Fatalf("expected insufficient funds, got %v", err)
	}
	if request.Status != StatusFailed {
		t.Fatalf("request status = %s, want FAILED", request.Status)
	}
	balance := mustFundingBalance(t, accounts, 1, "USDT")
	if balance.Available != 100 || balance.Frozen != 0 {
		t.Fatalf("rejected withdrawal changed balance: %+v", balance)
	}
}

func TestIdempotencyKeyRejectsDifferentTerms(t *testing.T) {
	service, _, _ := newFundingTestService(t)
	if _, err := service.Deposit(context.Background(), DepositInput{
		UserID:         1,
		Currency:       "USDT",
		Amount:         100,
		IdempotencyKey: "same-key",
	}); err != nil {
		t.Fatal(err)
	}

	_, err := service.Deposit(context.Background(), DepositInput{
		UserID:         1,
		Currency:       "USDT",
		Amount:         101,
		IdempotencyKey: "same-key",
	})
	if !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("expected idempotency conflict, got %v", err)
	}
}

func TestConcurrentDepositWithSameIdempotencyKeyCreditsOnce(t *testing.T) {
	service, accounts, _ := newFundingTestService(t)

	const workers = 40
	var (
		wg       sync.WaitGroup
		firstID  string
		firstMu  sync.Mutex
		failures int64
	)
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			request, err := service.Deposit(context.Background(), DepositInput{
				UserID:         1,
				Currency:       "USDT",
				Amount:         1_000,
				IdempotencyKey: "concurrent-deposit",
			})
			if err != nil {
				atomic.AddInt64(&failures, 1)
				return
			}
			firstMu.Lock()
			if firstID == "" {
				firstID = request.ID
			} else if request.ID != firstID {
				atomic.AddInt64(&failures, 1)
			}
			firstMu.Unlock()
		}()
	}
	wg.Wait()

	if failures != 0 {
		t.Fatalf("concurrent idempotent deposits had %d failures", failures)
	}
	balance := mustFundingBalance(t, accounts, 1, "USDT")
	if balance.Available != 1_000 {
		t.Fatalf("concurrent deposits credited %d, want 1000", balance.Available)
	}
}

func TestValidTransitionTable(t *testing.T) {
	tests := []struct {
		kind Kind
		from Status
		to   Status
		want bool
	}{
		{KindDeposit, StatusPending, StatusProcessing, true},
		{KindDeposit, StatusProcessing, StatusApplying, true},
		{KindDeposit, StatusProcessing, StatusFailed, true},
		{KindWithdrawal, StatusProcessing, StatusApplying, true},
		{KindWithdrawal, StatusProcessing, StatusCompensating, true},
		{KindWithdrawal, StatusProcessing, StatusFailed, false},
		{KindDeposit, StatusApplying, StatusCompleted, true},
		{KindDeposit, StatusCompleted, StatusProcessing, false},
		{KindWithdrawal, StatusCompensating, StatusFailed, true},
	}
	for _, test := range tests {
		name := fmt.Sprintf("%s_%s_%s", test.kind, test.from, test.to)
		t.Run(name, func(t *testing.T) {
			if got := ValidTransition(test.kind, test.from, test.to); got != test.want {
				t.Fatalf("ValidTransition() = %v, want %v", got, test.want)
			}
		})
	}
}

func newFundingTestService(t testing.TB) (*Service, *account.Service, *custody.Mock) {
	t.Helper()
	accounts := account.NewService()
	mock := custody.NewMock()
	service, err := NewService(NewMemoryStore(), accounts, mock)
	if err != nil {
		t.Fatal(err)
	}
	configureFundingTestService(service)
	return service, accounts, mock
}

func configureFundingTestService(service *Service) {
	var id int64
	service.newID = func() (string, error) {
		return fmt.Sprintf("fund_%d", atomic.AddInt64(&id, 1)), nil
	}
	service.now = func() time.Time {
		return time.UnixMilli(1_700_000_000_000 + atomic.AddInt64(&id, 1))
	}
}

func mustFundingBalance(
	t *testing.T,
	accounts *account.Service,
	userID int64,
	currency string,
) account.BalanceSnapshot {
	t.Helper()
	balance, err := accounts.Balance(context.Background(), userID, currency)
	if err != nil {
		t.Fatal(err)
	}
	return balance
}

func seedFundingBalance(
	t *testing.T,
	accounts *account.Service,
	userID int64,
	currency string,
	amount account.Amount,
) {
	t.Helper()
	if _, err := accounts.EnsureAccount(context.Background(), userID, currency); err != nil {
		t.Fatal(err)
	}
	reference := fmt.Sprintf("seed-%d-%s-%d", userID, currency, amount)
	if _, err := accounts.CreditDeposit(
		context.Background(),
		reference,
		userID,
		currency,
		amount,
	); err != nil {
		t.Fatal(err)
	}
}

type failOnceAdapter struct {
	mu     sync.Mutex
	mock   *custody.Mock
	submit int
}

func (a *failOnceAdapter) Name() string {
	return a.mock.Name()
}

func (a *failOnceAdapter) Submit(
	ctx context.Context,
	request custody.Request,
) (custody.Result, error) {
	a.mu.Lock()
	a.submit++
	attempt := a.submit
	a.mu.Unlock()
	if attempt == 1 {
		return custody.Result{}, errors.New("temporary provider outage")
	}
	return a.mock.Submit(ctx, request)
}

func (a *failOnceAdapter) Status(
	ctx context.Context,
	request custody.Request,
	providerReference string,
) (custody.Result, error) {
	return a.mock.Status(ctx, request, providerReference)
}
