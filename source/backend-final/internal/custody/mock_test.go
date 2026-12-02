package custody

import (
	"context"
	"errors"
	"testing"
)

func TestMockSubmitAndStatusAreIdempotent(t *testing.T) {
	mock := NewMock()
	request := Request{
		RequestID: "request-1",
		Operation: OperationDeposit,
		UserID:    1,
		Currency:  "USDT",
		Amount:    100,
	}

	first, err := mock.Submit(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if first.State != StateCompleted || first.ProviderReference != "mock:request-1" {
		t.Fatalf("unexpected submit result: %+v", first)
	}
	repeated, err := mock.Submit(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if repeated != first {
		t.Fatalf("idempotent submit changed result: %+v != %+v", repeated, first)
	}

	status, err := mock.Status(context.Background(), request, first.ProviderReference)
	if err != nil {
		t.Fatal(err)
	}
	if status != first {
		t.Fatalf("status = %+v, want %+v", status, first)
	}

	mock.SetResult(request.RequestID, Result{
		State:             StatePending,
		ProviderReference: "provider-request-1",
	})
	status, err = mock.Status(context.Background(), request, "provider-request-1")
	if err != nil {
		t.Fatal(err)
	}
	if status.State != StatePending {
		t.Fatalf("status = %s, want PENDING", status.State)
	}
	if _, err := mock.Status(context.Background(), request, first.ProviderReference); !errors.Is(err, ErrRequestNotFound) {
		t.Fatalf("stale provider reference status error = %v", err)
	}
}
