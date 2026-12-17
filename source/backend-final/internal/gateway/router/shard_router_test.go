package router

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/controlplane"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/matchingrpc"
)

type fakeRoutes struct {
	mu    sync.RWMutex
	route controlplane.ShardRoute
}

func (f *fakeRoutes) LookupMarketRoute(string) (controlplane.ShardRoute, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.route, f.route.Endpoint != ""
}
func (f *fakeRoutes) set(route controlplane.ShardRoute) {
	f.mu.Lock()
	f.route = route
	f.mu.Unlock()
}

type fakeBackend struct {
	calls atomic.Int64
	send  func(context.Context, matchingrpc.Request) (matchingrpc.Response, error)
}

func (f *fakeBackend) Send(ctx context.Context, _ string, req matchingrpc.Request) (matchingrpc.Response, error) {
	f.calls.Add(1)
	return f.send(ctx, req)
}
func (f *fakeBackend) Close() error { return nil }

func TestShardRouterRefreshesEpochAfterLeaderChange(t *testing.T) {
	routes := &fakeRoutes{route: controlplane.ShardRoute{ShardID: "s0", Endpoint: "old:1", Epoch: 4, State: controlplane.ShardStateActive}}
	backend := &fakeBackend{}
	backend.send = func(_ context.Context, req matchingrpc.Request) (matchingrpc.Response, error) {
		if req.ExpectedEpoch == 4 {
			routes.set(controlplane.ShardRoute{ShardID: "s0", Endpoint: "new:1", Epoch: 5, State: controlplane.ShardStateActive})
			return matchingrpc.Response{Status: matchingrpc.StatusEpochMismatch, CurrentEpoch: 5}, nil
		}
		if req.ExpectedEpoch != 5 {
			t.Fatalf("expected refreshed epoch 5, got %d", req.ExpectedEpoch)
		}
		return matchingrpc.Response{Status: matchingrpc.StatusOK, OrderID: 42}, nil
	}
	r := NewShardRouter(routes, backend, RetryConfig{
		MaxAttempts: 3, RPCTimeout: time.Second, Backoff: time.Millisecond, MaxBackoff: time.Millisecond, Jitter: time.Millisecond,
	}, BreakerConfig{MinRequests: 100})

	resp, err := r.Send(context.Background(), matchingrpc.Request{Symbol: "BTC-USDT", Type: matchingrpc.CmdPlaceLimit, ClientOrderID: "idem-1"})
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	if resp.Status != matchingrpc.StatusOK || resp.OrderID != 42 {
		t.Fatalf("unexpected response: %+v", resp)
	}
	if got := backend.calls.Load(); got != 2 {
		t.Fatalf("expected two attempts, got %d", got)
	}
}

func TestShardRouterDoesNotRetryNonIdempotentNetworkFailure(t *testing.T) {
	routes := &fakeRoutes{route: controlplane.ShardRoute{ShardID: "s0", Endpoint: "old:1", Epoch: 1, State: controlplane.ShardStateActive}}
	backend := &fakeBackend{send: func(context.Context, matchingrpc.Request) (matchingrpc.Response, error) {
		return matchingrpc.Response{}, errors.New("connection reset")
	}}
	r := NewShardRouter(routes, backend, RetryConfig{
		MaxAttempts: 3, RPCTimeout: time.Second, Backoff: time.Millisecond, Jitter: time.Millisecond,
	}, BreakerConfig{MinRequests: 100})

	_, err := r.Send(context.Background(), matchingrpc.Request{Symbol: "BTC-USDT", Type: matchingrpc.CmdPlaceLimit})
	if err == nil {
		t.Fatal("expected network error")
	}
	if got := backend.calls.Load(); got != 1 {
		t.Fatalf("non-idempotent command retried %d times", got)
	}
}

func TestShardRouterRetriesExplicitLeadershipTransitions(t *testing.T) {
	routes := &fakeRoutes{route: controlplane.ShardRoute{ShardID: "s0", Endpoint: "old:1", Epoch: 1, State: controlplane.ShardStateActive}}
	var calls atomic.Int64
	backend := &fakeBackend{send: func(context.Context, matchingrpc.Request) (matchingrpc.Response, error) {
		switch calls.Add(1) {
		case 1:
			return matchingrpc.Response{Status: matchingrpc.StatusNotLeader}, nil
		case 2:
			return matchingrpc.Response{Status: matchingrpc.StatusEpochMismatch}, nil
		default:
			return matchingrpc.Response{Status: matchingrpc.StatusOK}, nil
		}
	}}
	r := NewShardRouter(routes, backend, RetryConfig{
		MaxAttempts: 3, RPCTimeout: time.Second, Backoff: time.Millisecond, MaxBackoff: time.Millisecond, Jitter: time.Millisecond,
	}, BreakerConfig{MinRequests: 100})

	resp, err := r.Send(context.Background(), matchingrpc.Request{Symbol: "BTC-USDT", Type: matchingrpc.CmdPlaceLimit})
	if err != nil || resp.Status != matchingrpc.StatusOK {
		t.Fatalf("unexpected result: resp=%+v err=%v", resp, err)
	}
	if got := calls.Load(); got != 3 {
		t.Fatalf("expected three attempts, got %d", got)
	}
}

func TestShardRouterRetriesIdempotentNetworkFailure(t *testing.T) {
	routes := &fakeRoutes{route: controlplane.ShardRoute{ShardID: "s0", Endpoint: "old:1", Epoch: 1, State: controlplane.ShardStateActive}}
	var calls atomic.Int64
	backend := &fakeBackend{send: func(context.Context, matchingrpc.Request) (matchingrpc.Response, error) {
		if calls.Add(1) == 1 {
			return matchingrpc.Response{}, errors.New("connection reset")
		}
		return matchingrpc.Response{Status: matchingrpc.StatusOK}, nil
	}}
	r := NewShardRouter(routes, backend, RetryConfig{
		MaxAttempts: 3, RPCTimeout: time.Second, Backoff: time.Millisecond, MaxBackoff: time.Millisecond, Jitter: time.Millisecond,
	}, BreakerConfig{MinRequests: 100})

	resp, err := r.Send(context.Background(), matchingrpc.Request{
		Symbol: "BTC-USDT", Type: matchingrpc.CmdPlaceLimit, ClientOrderID: "idem-2",
	})
	if err != nil || resp.Status != matchingrpc.StatusOK {
		t.Fatalf("unexpected result: resp=%+v err=%v", resp, err)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("expected exactly two calls, got %d", got)
	}
}
