package router

import (
	"context"
	"errors"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/matchingrpc"
)

var (
	// ErrCircuitOpen is returned before a network call when a shard circuit is open.
	ErrCircuitOpen = errors.New("gateway/router: shard circuit open")
	// ErrNoRoute is returned when the control plane has no active route for a symbol.
	ErrNoRoute = errors.New("gateway/router: no active route")
)

// MatchingBackend is the wire-level dependency used by ShardRouter.
// The default implementation is a fixed matchingrpc connection pool; tests can
// inject deterministic in-process implementations.
type MatchingBackend interface {
	Send(ctx context.Context, endpoint string, req matchingrpc.Request) (matchingrpc.Response, error)
	Close() error
}

// RouteLookup is the local, non-blocking control-plane lookup contract.
type RouteLookup interface {
	LookupMarketRoute(symbol string) (route Route, ok bool)
}

// Route is the subset of control-plane state needed on the data path.
type Route struct {
	ShardID  string
	Endpoint string
	Epoch    uint64
	Active   bool
}
