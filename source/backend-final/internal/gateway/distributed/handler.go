package distributed

import (
	"context"
	"errors"
	"math"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/controlplane"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/gateway/router"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/matchingrpc"
	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/protocol/consts"
	"github.com/sirupsen/logrus"
)

// ControlPlane is the subset of business control-plane state used by HTTP handlers.
type ControlPlane interface {
	Snapshot() *controlplane.RouteSnapshot
	LookupMarketRoute(symbol string) (controlplane.ShardRoute, bool)
	TradingMode() controlplane.TradingMode
}

// Routes is the subset of the matching RPC router used by HTTP handlers.
type Routes interface {
	Send(ctx context.Context, req matchingrpc.Request) (matchingrpc.Response, error)
	Ready() error
}

// InfraSnapshot supplies optional K3s infrastructure state for operators.
type InfraSnapshot interface {
	Snapshot() any
}

// Config is immutable per process.
type Config struct {
	InstanceID     string
	RequestTimeout time.Duration
	DevBypassAuth  bool
	RiskEnabled    bool
	RiskPartitions int
}

// Handler is the distributed gateway service.
type Handler struct {
	cfg      Config
	control  ControlPlane
	routes   Routes
	risk     PreTradeRiskClient
	infra    func() any
	readyMu  sync.RWMutex
	readyErr func() error
}

func NewHandler(cfg Config, control ControlPlane, routes Routes, riskClient PreTradeRiskClient, infra func() any) *Handler {
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = 1500 * time.Millisecond
	}
	if cfg.RiskPartitions <= 0 {
		cfg.RiskPartitions = 16
	}
	if riskClient == nil && cfg.RiskEnabled {
		riskClient = NewLocalLedgerRisk(cfg.RiskPartitions)
	}
	h := &Handler{cfg: cfg, control: control, routes: routes, risk: riskClient, infra: infra}
	h.readyErr = h.readiness
	return h
}

// Ready is used by /readyz and observability checks.
func (h *Handler) Ready() error {
	h.readyMu.RLock()
	check := h.readyErr
	h.readyMu.RUnlock()
	if check == nil {
		return nil
	}
	return check()
}

func (h *Handler) readiness() error {
	if h.control == nil {
		return errors.New("control plane unavailable")
	}
	if h.routes == nil {
		return errors.New("matching router unavailable")
	}
	return h.routes.Ready()
}

func (h *Handler) Livez(_ context.Context, ctx *app.RequestContext) {
	ctx.String(consts.StatusOK, "ok\n")
}

func (h *Handler) Readyz(_ context.Context, ctx *app.RequestContext) {
	if err := h.Ready(); err != nil {
		ctx.String(consts.StatusServiceUnavailable, "%s\n", err.Error())
		return
	}
	ctx.String(consts.StatusOK, "ready\n")
}

func (h *Handler) SnapshotRoutes(_ context.Context, ctx *app.RequestContext) {
	ctx.JSON(consts.StatusOK, h.control.Snapshot())
}

func (h *Handler) Infrastructure(_ context.Context, ctx *app.RequestContext) {
	if h.infra == nil {
		ctx.JSON(consts.StatusOK, map[string]any{"shards": map[string]any{}})
		return
	}
	ctx.JSON(consts.StatusOK, h.infra())
}

func (h *Handler) CreditAccount(_ context.Context, ctx *app.RequestContext) {
	if h.risk == nil {
		ctx.AbortWithStatusJSON(consts.StatusServiceUnavailable, map[string]string{"error": "risk service disabled"})
		return
	}
	uid, err := strconv.ParseInt(ctx.Param("userID"), 10, 64)
	if err != nil || uid <= 0 {
		ctx.AbortWithStatusJSON(consts.StatusBadRequest, map[string]string{"error": "valid userID required"})
		return
	}
	var req struct {
		Asset  string `json:"asset"`
		Amount int64  `json:"amount"`
	}
	if err := ctx.BindJSON(&req); err != nil || req.Asset == "" || req.Amount <= 0 {
		ctx.AbortWithStatusJSON(consts.StatusBadRequest, map[string]string{"error": "asset and positive amount required"})
		return
	}
	if err := h.risk.Credit(uid, req.Asset, req.Amount); err != nil {
		ctx.AbortWithStatusJSON(consts.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	ctx.JSON(consts.StatusOK, h.risk.BalanceOf(uid, req.Asset))
}

func (h *Handler) AccountBalance(_ context.Context, ctx *app.RequestContext) {
	if h.risk == nil {
		ctx.AbortWithStatusJSON(consts.StatusServiceUnavailable, map[string]string{"error": "risk service disabled"})
		return
	}
	uid, err := strconv.ParseInt(ctx.Param("userID"), 10, 64)
	asset := strings.TrimSpace(ctx.Query("asset"))
	if err != nil || uid <= 0 || asset == "" {
		ctx.AbortWithStatusJSON(consts.StatusBadRequest, map[string]string{"error": "valid userID and asset query required"})
		return
	}
	ctx.JSON(consts.StatusOK, h.risk.BalanceOf(uid, asset))
}

func (h *Handler) PlaceOrder(c context.Context, ctx *app.RequestContext) {
	mode := h.control.TradingMode()
	if mode == controlplane.TradingModeHalted {
		ctx.AbortWithStatusJSON(consts.StatusServiceUnavailable, map[string]string{"error": "trading halted"})
		return
	}
	if mode == controlplane.TradingModeCancelOnly {
		ctx.AbortWithStatusJSON(consts.StatusConflict, map[string]string{"error": "cancel-only mode"})
		return
	}

	var body PlaceOrderRequest
	if err := ctx.BindJSON(&body); err != nil {
		ctx.AbortWithStatusJSON(consts.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if err := body.Validate(); err != nil {
		ctx.AbortWithStatusJSON(consts.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}

	cmdType := matchingrpc.CmdPlaceLimit
	if strings.EqualFold(body.Type, "MARKET") {
		cmdType = matchingrpc.CmdPlaceMarket
	}

	var reserveKey string
	if h.risk != nil && body.ClientOrderID != "" && body.UserID > 0 {
		if asset, amount, ok := reserveShape(body); ok {
			if b := h.risk.BalanceOf(body.UserID, asset); b.Available > 0 || b.Frozen > 0 {
				reserveKey = body.Symbol + ":" + body.ClientOrderID
				if err := h.risk.Reserve(reserveKey, body.UserID, asset, amount); err != nil {
					ctx.AbortWithStatusJSON(consts.StatusConflict, map[string]string{"error": err.Error()})
					return
				}
			}
		}
	}

	reqCtx, cancel := context.WithTimeout(c, h.cfg.RequestTimeout)
	defer cancel()
	resp, err := h.routes.Send(reqCtx, matchingrpc.Request{
		ShardID:       h.shardID(body.Symbol),
		Symbol:        body.Symbol,
		Type:          cmdType,
		UserID:        body.UserID,
		ClientOrderID: body.ClientOrderID,
		Bid:           body.Bid,
		PriceTicks:    body.PriceTicks,
		QtyLots:       body.QtyLots,
	})
	if err != nil {
		// A transport failure has an unknown execution outcome. Keeping the
		// reservation frozen is safer than releasing funds for an order that
		// matching-core may have accepted.
		h.writeRouterError(ctx, err)
		return
	}
	if resp.Status != matchingrpc.StatusOK {
		h.release(reserveKey, body.UserID)
	}
	h.writeMatchingResponse(ctx, resp)
}

func (h *Handler) CancelOrder(c context.Context, ctx *app.RequestContext) {
	orderID, err := strconv.ParseUint(ctx.Param("id"), 10, 64)
	symbol := strings.TrimSpace(ctx.Query("symbol"))
	if symbol == "" {
		symbol = strings.TrimSpace(ctx.Query("market"))
	}
	if symbol == "" || err != nil || orderID == 0 {
		ctx.AbortWithStatusJSON(consts.StatusBadRequest, map[string]string{"error": "valid id and symbol query param required"})
		return
	}
	reqCtx, cancel := context.WithTimeout(c, h.cfg.RequestTimeout)
	defer cancel()
	resp, err := h.routes.Send(reqCtx, matchingrpc.Request{
		ShardID: h.shardID(symbol),
		Symbol:  symbol,
		Type:    matchingrpc.CmdCancelOrder,
		OrderID: orderID,
	})
	if err != nil {
		h.writeRouterError(ctx, err)
		return
	}
	h.writeMatchingResponse(ctx, resp)
}

func (h *Handler) shardID(symbol string) string {
	if h.control == nil {
		return ""
	}
	if route, ok := h.control.LookupMarketRoute(symbol); ok {
		return route.ShardID
	}
	return ""
}

func (h *Handler) release(key string, userID int64) {
	if key != "" && h.risk != nil {
		_ = h.risk.Release(key, userID)
	}
}

func (h *Handler) writeRouterError(ctx *app.RequestContext, err error) {
	switch {
	case errors.Is(err, router.ErrNoRoute):
		ctx.AbortWithStatusJSON(consts.StatusServiceUnavailable, map[string]string{"error": err.Error()})
	case errors.Is(err, router.ErrCircuitOpen):
		ctx.AbortWithStatusJSON(consts.StatusServiceUnavailable, map[string]string{"error": err.Error()})
	case errors.Is(err, context.DeadlineExceeded):
		ctx.AbortWithStatusJSON(consts.StatusGatewayTimeout, map[string]string{"error": err.Error()})
	default:
		var netErr net.Error
		if errors.As(err, &netErr) || errors.Is(err, context.Canceled) {
			ctx.AbortWithStatusJSON(consts.StatusBadGateway, map[string]string{"error": err.Error()})
			return
		}
		logrus.WithError(err).Warn("gateway matching route failed")
		ctx.AbortWithStatusJSON(consts.StatusBadGateway, map[string]string{"error": err.Error()})
	}
}

func (h *Handler) writeMatchingResponse(ctx *app.RequestContext, resp matchingrpc.Response) {
	code := consts.StatusOK
	switch resp.Status {
	case matchingrpc.StatusOK:
		code = consts.StatusOK
	case matchingrpc.StatusOverloaded:
		code = consts.StatusTooManyRequests
	case matchingrpc.StatusNotLeader, matchingrpc.StatusEpochMismatch:
		code = consts.StatusServiceUnavailable
	case matchingrpc.StatusRejected:
		code = consts.StatusUnprocessableEntity
	default:
		code = consts.StatusBadGateway
	}
	ctx.JSON(code, resp)
}

func reserveShape(body PlaceOrderRequest) (asset string, amount int64, ok bool) {
	parts := strings.SplitN(body.Symbol, "-", 2)
	if len(parts) != 2 {
		return "", 0, false
	}
	asset, amount = parts[0], body.QtyLots
	if body.Bid && body.PriceTicks > 0 {
		if body.QtyLots > math.MaxInt64/body.PriceTicks {
			return "", 0, false
		}
		asset = parts[1]
		amount = body.PriceTicks * body.QtyLots
	}
	return asset, amount, amount > 0
}

// SetReadyCheck replaces readiness in integration tests.
func (h *Handler) SetReadyCheck(check func() error) {
	h.readyMu.Lock()
	h.readyErr = check
	h.readyMu.Unlock()
}
