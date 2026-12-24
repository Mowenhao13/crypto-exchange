package middleware

import (
	"context"
	"net/http"
	"strings"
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

func TestCORSAllowsConfiguredBrowserPreflight(t *testing.T) {
	engine := server.New().Engine
	engine.Use(CORS("http://localhost:3001"))
	engine.POST("/orders", func(_ context.Context, ctx *app.RequestContext) {
		ctx.String(consts.StatusOK, "ok")
	})

	resp := ut.PerformRequest(
		engine,
		http.MethodOptions,
		"/orders",
		nil,
		ut.Header{Key: "Origin", Value: "http://localhost:3001"},
		ut.Header{Key: "Access-Control-Request-Method", Value: http.MethodPost},
		ut.Header{Key: "Access-Control-Request-Headers", Value: "Authorization, X-API-Key, Idempotency-Key"},
	)
	if resp.Code != consts.StatusNoContent {
		t.Fatalf("preflight status=%d body=%s", resp.Code, resp.Body.String())
	}
	if got := resp.Header().Get("Access-Control-Allow-Origin"); got != "http://localhost:3001" {
		t.Fatalf("allow origin=%q", got)
	}
	for _, header := range []string{"Authorization", "X-API-Key", "Idempotency-Key"} {
		if !strings.Contains(resp.Header().Get("Access-Control-Allow-Headers"), header) {
			t.Fatalf("allow headers missing %s: %q", header, resp.Header().Get("Access-Control-Allow-Headers"))
		}
	}
}

func TestCORSRejectsUnconfiguredPreflightOrigin(t *testing.T) {
	engine := server.New().Engine
	engine.Use(CORS("http://localhost:3001"))
	engine.POST("/orders", func(_ context.Context, ctx *app.RequestContext) {
		t.Fatal("preflight reached business handler")
	})

	resp := ut.PerformRequest(
		engine,
		http.MethodOptions,
		"/orders",
		nil,
		ut.Header{Key: "Origin", Value: "https://evil.example"},
		ut.Header{Key: "Access-Control-Request-Method", Value: http.MethodPost},
	)
	if resp.Code != consts.StatusForbidden {
		t.Fatalf("preflight status=%d", resp.Code)
	}
	if got := resp.Header().Get("Access-Control-Allow-Origin"); got != "" {
		t.Fatalf("unexpected allow origin=%q", got)
	}
}
