package distributed

import (
	"context"
	"errors"
	"testing"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/controlplane"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/gateway/router"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/matchingrpc"
	"github.com/cloudwego/hertz/pkg/app"
)

type fakeControl struct {
	mode controlplane.TradingMode
}

func (f fakeControl) Snapshot() *controlplane.RouteSnapshot {
	return &controlplane.RouteSnapshot{TradingMode: f.mode}
}
func (f fakeControl) LookupMarketRoute(symbol string) (controlplane.ShardRoute, bool) {
	return controlplane.ShardRoute{ShardID: "s0", Endpoint: "fake", Epoch: 1, State: controlplane.ShardStateActive}, symbol != ""
}
func (f fakeControl) TradingMode() controlplane.TradingMode { return f.mode }

type fakeRoutes struct {
	resp matchingrpc.Response
	err  error
	req  matchingrpc.Request
}

func (f *fakeRoutes) Send(_ context.Context, req matchingrpc.Request) (matchingrpc.Response, error) {
	f.req = req
	return f.resp, f.err
}
func (f *fakeRoutes) Ready() error { return nil }

func TestWriteMatchingResponseStatusMapping(t *testing.T) {
	h := &Handler{}
	cases := map[matchingrpc.StatusCode]int{
		matchingrpc.StatusOK:            200,
		matchingrpc.StatusOverloaded:    429,
		matchingrpc.StatusNotLeader:     503,
		matchingrpc.StatusEpochMismatch: 503,
		matchingrpc.StatusRejected:      422,
		matchingrpc.StatusInternalError: 502,
	}
	for status, want := range cases {
		ctx := hertzContext()
		h.writeMatchingResponse(ctx, matchingrpc.Response{Status: status})
		if got := ctx.Response.StatusCode(); got != want {
			t.Fatalf("status %s mapped to %d, want %d", status, got, want)
		}
	}
}

func TestWriteRouterErrorMapping(t *testing.T) {
	h := &Handler{}
	cases := []struct {
		err  error
		want int
	}{
		{router.ErrNoRoute, 503},
		{router.ErrCircuitOpen, 503},
		{context.DeadlineExceeded, 504},
		{errors.New("dial failure"), 502},
	}
	for _, tc := range cases {
		ctx := hertzContext()
		h.writeRouterError(ctx, tc.err)
		if got := ctx.Response.StatusCode(); got != tc.want {
			t.Fatalf("%v mapped to %d, want %d", tc.err, got, tc.want)
		}
	}
}

func TestReadyRequiresRouter(t *testing.T) {
	h := NewHandler(Config{}, fakeControl{mode: controlplane.TradingModeNormal}, nil, nil, nil)
	if err := h.Ready(); err == nil {
		t.Fatal("expected readiness failure without router")
	}
	h = NewHandler(Config{}, fakeControl{mode: controlplane.TradingModeNormal}, &fakeRoutes{}, nil, nil)
	if err := h.Ready(); err != nil {
		t.Fatalf("unexpected readiness error: %v", err)
	}
}

func hertzContext() *app.RequestContext {
	return app.NewContext(8)
}
