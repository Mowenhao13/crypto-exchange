// Package middleware contains the shared Hertz onion pipeline used by the
// distributed and monolithic gateways.
package middleware

import (
	"context"
	"fmt"
	"log"
	"runtime/debug"
	"strings"
	"sync/atomic"
	"time"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/protocol/consts"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	semconv "go.opentelemetry.io/otel/semconv/v1.37.0"
	"go.opentelemetry.io/otel/trace"
)

// Recovery catches handler panics and returns a stable JSON error.
func Recovery() app.HandlerFunc {
	return func(c context.Context, ctx *app.RequestContext) {
		defer func() {
			if v := recover(); v != nil {
				log.Printf("gateway panic route=%s err=%v\n%s", ctx.FullPath(), v, debug.Stack())
				ctx.AbortWithStatusJSON(consts.StatusInternalServerError, map[string]string{
					"error": "internal server error",
				})
			}
		}()
		ctx.Next(c)
	}
}

// Tracing extracts W3C trace context into the request context and starts a
// server span. The span is exported to matchingrpc by ShardRouter.
func Tracing(serviceName string) app.HandlerFunc {
	tracer := otel.Tracer(serviceName)
	return func(c context.Context, ctx *app.RequestContext) {
		carrier := propagation.MapCarrier{}
		ctx.Request.Header.VisitAll(func(k, v []byte) {
			carrier.Set(string(k), string(v))
		})
		parent := otel.GetTextMapPropagator().Extract(c, carrier)
		route := string(ctx.FullPath())
		if route == "" {
			route = string(ctx.Path())
		}
		c, span := tracer.Start(parent, string(ctx.Method())+" "+route,
			trace.WithSpanKind(trace.SpanKindServer),
			trace.WithAttributes(semconv.HTTPRequestMethodKey.String(string(ctx.Method()))),
		)
		defer span.End()
		ctx.Next(c)
		span.SetAttributes(semconv.HTTPResponseStatusCode(ctx.Response.StatusCode()))
	}
}

// InFlight bounds concurrent requests and fails fast with 429 when saturated.
type InFlight struct {
	limit int64
	cur   atomic.Int64
}

func NewInFlight(limit int64) *InFlight {
	if limit <= 0 {
		limit = 4096
	}
	return &InFlight{limit: limit}
}

func (f *InFlight) Middleware() app.HandlerFunc {
	return func(c context.Context, ctx *app.RequestContext) {
		n := f.cur.Add(1)
		if n > f.limit {
			f.cur.Add(-1)
			ctx.Header("Retry-After", "1")
			ctx.AbortWithStatusJSON(consts.StatusTooManyRequests, map[string]string{
				"error": "gateway inflight limit exceeded",
			})
			return
		}
		defer f.cur.Add(-1)
		ctx.Next(c)
	}
}

func (f *InFlight) Current() int64 { return f.cur.Load() }

// RateLimit applies a local token bucket per authenticated user.
type RateLimit struct {
	store *bucketStore
}

func NewRateLimit(perSecond float64, burst int) *RateLimit {
	return &RateLimit{store: newBucketStore(perSecond, burst)}
}

func (r *RateLimit) Middleware(userID func(*app.RequestContext) int64) app.HandlerFunc {
	return func(c context.Context, ctx *app.RequestContext) {
		uid := userID(ctx)
		if uid <= 0 {
			ctx.Next(c)
			return
		}
		if !r.store.allow(uid, time.Now()) {
			ctx.Header("Retry-After", "1")
			ctx.AbortWithStatusJSON(consts.StatusTooManyRequests, map[string]string{
				"error": "rate limit exceeded",
			})
			return
		}
		ctx.Next(c)
	}
}

// TradingGate blocks writes according to the control-plane trading mode.
type TradingGate struct {
	mode func() string
}

func NewTradingGate(mode func() string) *TradingGate {
	return &TradingGate{mode: mode}
}

func (g *TradingGate) Middleware() app.HandlerFunc {
	return func(c context.Context, ctx *app.RequestContext) {
		mode := strings.ToUpper(strings.TrimSpace(g.mode()))
		switch mode {
		case "HALTED":
			ctx.AbortWithStatusJSON(consts.StatusServiceUnavailable, map[string]string{
				"error": "trading halted",
			})
			return
		case "CANCEL_ONLY":
			if !strings.EqualFold(string(ctx.Method()), consts.MethodDelete) {
				ctx.AbortWithStatusJSON(consts.StatusConflict, map[string]string{
					"error": "cancel-only mode",
				})
				return
			}
		}
		ctx.Next(c)
	}
}

// CORS applies the browser access policy shared by every gateway entrypoint.
func CORS(allowedOrigins ...string) app.HandlerFunc {
	origins := make(map[string]struct{}, len(allowedOrigins))
	for _, origin := range allowedOrigins {
		if origin = strings.TrimSpace(origin); origin != "" {
			origins[origin] = struct{}{}
		}
	}
	allowedHeaders := strings.Join([]string{
		"Content-Type",
		"Authorization",
		"X-API-Key",
		"Idempotency-Key",
		"X-Timestamp",
		"X-Signature",
	}, ", ")
	allowedMethods := strings.Join([]string{
		consts.MethodGet,
		consts.MethodPost,
		consts.MethodDelete,
		consts.MethodOptions,
	}, ", ")

	return func(c context.Context, ctx *app.RequestContext) {
		origin := string(ctx.GetHeader("Origin"))
		_, allowed := origins[origin]
		if origin != "" && allowed {
			ctx.Header("Access-Control-Allow-Origin", origin)
			ctx.Header("Vary", "Origin")
		}
		if !strings.EqualFold(string(ctx.Method()), consts.MethodOptions) {
			ctx.Next(c)
			return
		}

		ctx.Header("Access-Control-Allow-Methods", allowedMethods)
		ctx.Header("Access-Control-Allow-Headers", allowedHeaders)
		ctx.Header("Access-Control-Max-Age", "600")
		if origin != "" && !allowed {
			ctx.AbortWithStatus(consts.StatusForbidden)
			return
		}
		ctx.AbortWithStatus(consts.StatusNoContent)
	}
}

// RequestID propagates an inbound request id and emits it on the response.
func RequestID() app.HandlerFunc {
	return func(c context.Context, ctx *app.RequestContext) {
		id := string(ctx.GetHeader("X-Request-ID"))
		if id == "" {
			id = fmt.Sprintf("%d", time.Now().UnixNano())
		}
		ctx.Header("X-Request-ID", id)
		ctx.Next(c)
	}
}
