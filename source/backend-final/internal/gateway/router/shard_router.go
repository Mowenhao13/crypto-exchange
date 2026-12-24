package router

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/controlplane"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/matchingrpc"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

// RouteSource resolves the latest local control-plane snapshot on every attempt.
// Implementations must be non-blocking.
type RouteSource interface {
	LookupMarketRoute(symbol string) (controlplane.ShardRoute, bool)
}

// RetryConfig defines the end-to-end retry budget for one gateway request.
type RetryConfig struct {
	MaxAttempts int
	RPCTimeout  time.Duration
	Backoff     time.Duration
	MaxBackoff  time.Duration
	Jitter      time.Duration
}

func (c RetryConfig) normalized() RetryConfig {
	if c.MaxAttempts <= 0 {
		c.MaxAttempts = 3
	}
	if c.RPCTimeout <= 0 {
		c.RPCTimeout = 400 * time.Millisecond
	}
	if c.Backoff <= 0 {
		c.Backoff = 30 * time.Millisecond
	}
	if c.MaxBackoff <= 0 {
		c.MaxBackoff = 120 * time.Millisecond
	}
	if c.Jitter <= 0 {
		c.Jitter = 15 * time.Millisecond
	}
	return c
}

// ShardRouter resolves symbols from the local control-plane snapshot and sends
// requests through the fixed connection pool with per-shard circuit isolation.
type ShardRouter struct {
	routes  RouteSource
	backend MatchingBackend
	breaker *breakerPool
	retry   RetryConfig
}

func NewShardRouter(routes RouteSource, backend MatchingBackend, retry RetryConfig, breaker BreakerConfig) *ShardRouter {
	return &ShardRouter{
		routes:  routes,
		backend: backend,
		breaker: newBreakerPool(breaker),
		retry:   retry.normalized(),
	}
}

// Send executes one command with Epoch refresh on every retry.
func (r *ShardRouter) Send(ctx context.Context, req matchingrpc.Request) (matchingrpc.Response, error) {
	if r == nil || r.routes == nil || r.backend == nil {
		return matchingrpc.Response{}, errors.New("gateway/router: router is not configured")
	}

	traceParent := traceParentFromContext(ctx)
	var lastErr error
	for attempt := 0; attempt < r.retry.MaxAttempts; attempt++ {
		if attempt > 0 {
			if err := sleepWithContext(ctx, r.backoff(attempt)); err != nil {
				return matchingrpc.Response{}, err
			}
		}

		route, ok := r.routes.LookupMarketRoute(req.Symbol)
		if !ok || route.State != controlplane.ShardStateActive || route.Endpoint == "" {
			return matchingrpc.Response{}, ErrNoRoute
		}

		key := route.ShardID + "|" + route.Endpoint
		cb := r.breaker.get(key)
		if !cb.allow() {
			return matchingrpc.Response{}, ErrCircuitOpen
		}

		attemptReq := req
		attemptReq.ExpectedEpoch = route.Epoch
		if traceParent != "" {
			attemptReq.TraceParent = traceParent
		}
		attemptCtx, cancel := context.WithTimeout(ctx, r.retry.RPCTimeout)
		resp, err := r.backend.Send(attemptCtx, route.Endpoint, attemptReq)
		cancel()

		if err == nil {
			if retryableStatus(resp.Status) && attempt+1 < r.retry.MaxAttempts {
				// NOT_LEADER / EPOCH_MISMATCH are explicit non-execution
				// signals, not endpoint health failures. Retrying them must not
				// count toward the circuit-breaker failure ratio.
				cb.record(true)
				lastErr = fmt.Errorf("gateway/router: retryable matching status %s", resp.Status)
				continue
			}
			// Explicit business rejections are not breaker failures.
			if isInfrastructureStatus(resp.Status) {
				cb.record(false)
			} else {
				cb.record(true)
			}
			return resp, nil
		}

		cb.record(false)
		lastErr = err
		if !retryableTransportError(req, err, attempt+1 < r.retry.MaxAttempts) || attempt+1 >= r.retry.MaxAttempts {
			return matchingrpc.Response{}, err
		}
	}
	if lastErr == nil {
		lastErr = context.DeadlineExceeded
	}
	return matchingrpc.Response{}, lastErr
}

// Ready reports that at least one route is active and not fully circuit-broken.
func (r *ShardRouter) Ready() error {
	if r == nil || r.routes == nil {
		return errors.New("gateway/router: route source unavailable")
	}
	if r.breaker.anyOpen() {
		return ErrCircuitOpen
	}
	return nil
}

func retryableStatus(status matchingrpc.StatusCode) bool {
	return status == matchingrpc.StatusNotLeader || status == matchingrpc.StatusEpochMismatch
}

func isInfrastructureStatus(status matchingrpc.StatusCode) bool {
	return status == matchingrpc.StatusInternalError
}

func retryableTransportError(req matchingrpc.Request, err error, hasAttemptLeft bool) bool {
	if !hasAttemptLeft || errors.Is(err, context.Canceled) {
		return false
	}
	// Unknown outcomes are retried only when the matching-core command is
	// idempotent. Read-only and cancel commands are safe as well. Retry sleeps
	// observe the outer context, so an exhausted request budget stops here.
	if req.Type == matchingrpc.CmdGetSnapshot || req.Type == matchingrpc.CmdCancelOrder {
		return true
	}
	return req.ClientOrderID != ""
}

func (r *ShardRouter) backoff(attempt int) time.Duration {
	d := r.retry.Backoff
	for i := 1; i < attempt; i++ {
		d *= 2
		if d >= r.retry.MaxBackoff {
			d = r.retry.MaxBackoff
			break
		}
	}
	if d > r.retry.MaxBackoff {
		d = r.retry.MaxBackoff
	}
	if r.retry.Jitter > 0 {
		d += time.Duration(rand.Int64N(int64(r.retry.Jitter*2+1))) - r.retry.Jitter
	}
	return d
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func traceParentFromContext(ctx context.Context) string {
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	return carrier.Get("traceparent")
}
