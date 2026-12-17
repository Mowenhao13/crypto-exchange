package middleware

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/app/server"
	"github.com/cloudwego/hertz/pkg/common/ut"
	"github.com/cloudwego/hertz/pkg/protocol/consts"
)

func TestInFlightRejectsWhenSaturated(t *testing.T) {
	engine := server.New().Engine
	inflight := NewInFlight(1)
	release := make(chan struct{})
	engine.Use(inflight.Middleware())
	engine.GET("/hold", func(_ context.Context, ctx *app.RequestContext) {
		<-release
		ctx.String(consts.StatusOK, "ok")
	})
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = ut.PerformRequest(engine, http.MethodGet, "/hold", nil)
	}()
	waitFor(t, func() bool { return inflight.Current() == 1 })
	resp := ut.PerformRequest(engine, http.MethodGet, "/hold", nil)
	if resp.Code != consts.StatusTooManyRequests {
		t.Fatalf("expected 429, got %d", resp.Code)
	}
	close(release)
	<-done
}

func TestTradingGateModes(t *testing.T) {
	for _, tc := range []struct {
		mode   string
		method string
		want   int
	}{
		{"HALTED", http.MethodDelete, consts.StatusServiceUnavailable},
		{"CANCEL_ONLY", http.MethodPost, consts.StatusConflict},
		{"CANCEL_ONLY", http.MethodDelete, consts.StatusOK},
		{"NORMAL", http.MethodPost, consts.StatusOK},
	} {
		engine := server.New().Engine
		engine.Use(NewTradingGate(func() string { return tc.mode }).Middleware())
		engine.Handle(tc.method, "/x", func(_ context.Context, ctx *app.RequestContext) {
			ctx.String(consts.StatusOK, "ok")
		})
		resp := ut.PerformRequest(engine, tc.method, "/x", nil)
		if resp.Code != tc.want {
			t.Fatalf("mode=%s method=%s got=%d want=%d", tc.mode, tc.method, resp.Code, tc.want)
		}
	}
}

func TestRateLimitPerUID(t *testing.T) {
	rl := NewRateLimit(1, 1)
	defer rl.store.close()
	engine := server.New().Engine
	engine.Use(rl.Middleware(func(ctx *app.RequestContext) int64 {
		if ctx.Query("uid") == "1" {
			return 1
		}
		return 2
	}))
	engine.GET("/x", func(_ context.Context, ctx *app.RequestContext) { ctx.String(consts.StatusOK, "ok") })
	if resp := ut.PerformRequest(engine, http.MethodGet, "/x?uid=1", nil); resp.Code != consts.StatusOK {
		t.Fatalf("first request status=%d", resp.Code)
	}
	if resp := ut.PerformRequest(engine, http.MethodGet, "/x?uid=1", nil); resp.Code != consts.StatusTooManyRequests {
		t.Fatalf("second request status=%d", resp.Code)
	}
	if resp := ut.PerformRequest(engine, http.MethodGet, "/x?uid=2", nil); resp.Code != consts.StatusOK {
		t.Fatalf("other uid status=%d", resp.Code)
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("condition not reached")
}
