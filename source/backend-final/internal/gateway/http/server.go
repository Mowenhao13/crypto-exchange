package httpapi

import (
	"context"
	"crypto/ecdsa"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"math/big"
	"net/http"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/auth"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/custody"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/funding"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/marketdata"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/messaging/kafka"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/observability"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/command"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/privatedata"
	userservice "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/user"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
	"github.com/sirupsen/logrus"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

const (
	MarketETH Market = "ETH"
	MarketBTC Market = "BTC"

	MarketOrder OrderType = "MARKET"
	LimitOrder  OrderType = "LIMIT"

	defaultMarketProtectionBPS = 500
	exchangePrivateKey         = "4f3edf983ac636a65a842ce7c78d9aa706d3b113bce9c46f30d7d21715b23b1d"
)

type (
	OrderType string
	Market    string

	PlaceOrderRequest struct {
		UserID          int64
		Type            OrderType // limit or market
		Bid             bool
		Size            float64
		Price           float64
		ProtectionPrice float64
		QuantityUnit    string
		TimeInForce     string
		Market          Market
	}

	Order struct {
		UserID    int64
		ID        engine.OrderID
		Price     float64
		Size      float64
		Bid       bool
		Timestamp int64
	}

	OrderbookData struct {
		TotalBidVolume float64
		TotalAskVolume float64
		Asks           []*Order
		Bids           []*Order
	}

	UserOrder struct {
		Market Market
		ID     engine.OrderID
	}

	APIError struct {
		Error string
	}
)

func StartServer(
	users *userservice.Service,
	accounts *account.Service,
	authService *auth.Service,
	fundingService *funding.Service,
	publishers ...kafka.EventPublisher,
) {
	telemetry, err := observability.Setup(context.Background(), observability.Config{
		ServiceName:    "crypto-exchange",
		ServiceVersion: os.Getenv("BUILD_VERSION"),
		MetricsAddr:    envOrDefault("EXCHANGE_METRICS_ADDR", "127.0.0.1:39090"),
		PprofEnabled:   envBoolOrDefault("EXCHANGE_PPROF_ENABLED", true),
	})
	if err != nil {
		log.Fatalf("initialize telemetry: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := telemetry.Shutdown(ctx); err != nil {
			logrus.WithError(err).Warn("telemetry shutdown failed")
		}
	}()

	e := echo.New()
	e.HTTPErrorHandler = httpErrorHandler
	e.Use(middleware.CORSWithConfig(middleware.CORSConfig{
		AllowOrigins: []string{"http://localhost:3001", "http://127.0.0.1:3001"},
		AllowMethods: []string{
			http.MethodGet,
			http.MethodPost,
			http.MethodDelete,
			http.MethodOptions,
		},
		AllowHeaders: []string{
			echo.HeaderContentType,
			echo.HeaderAuthorization,
			"X-API-Key",
			idempotencyHeader,
		},
	}))

	client, err := ethclient.Dial("http://localhost:8545")
	if err != nil {
		log.Fatal(err)
	}

	ex, err := NewExchange(exchangePrivateKey, client, users, accounts, authService, publishers...)
	if err != nil {
		log.Fatal(err)
	}
	if fundingService != nil {
		ex.setFundingService(fundingService)
	}

	ex.registerUser("829e924fdf021ba3dbbc4225edfece9aca04b929d6e75613329ca6f1d31c0bb4", 8)
	ex.registerUser("a453611d9419d0e56f499079478fd72c37b251a94bfde4d19872c44cf65386e3", 7)
	ex.registerUser("e485d098507f54e7733a205420dfddbe58db035fa577fc294ebd14db90767a52", 666)
	ex.seedDemoAccounts(context.Background())
	telemetry.SetChecks(
		func() error { return nil },
		ex.Ready,
	)
	if err := telemetry.RegisterExchangeMetrics(ex.ObservabilitySnapshot); err != nil {
		log.Fatalf("register exchange metrics: %v", err)
	}

	ex.registerRoutes(e)
	e.GET("/livez", func(c echo.Context) error {
		return c.String(http.StatusOK, "ok\n")
	})
	e.GET("/readyz", func(c echo.Context) error {
		if err := ex.Ready(); err != nil {
			return c.String(http.StatusServiceUnavailable, err.Error())
		}
		return c.String(http.StatusOK, "ready\n")
	})

	server := &http.Server{
		Addr:              serverAddress(),
		Handler:           otelhttp.NewHandler(e, "crypto-exchange.http"),
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("exchange HTTP server stopped: %v", err)
	}
}

func (ex *Exchange) registerRoutes(e *echo.Echo) {
	e.POST("/auth/login", ex.handleLogin)
	e.POST("/users", ex.handleCreateUser)
	e.POST("/api-keys", ex.sessionAuthorized(auth.PermissionAPIKeyManage, ex.handleCreateAPIKey))
	e.GET("/api-keys", ex.sessionAuthorized(auth.PermissionAPIKeyManage, ex.handleListAPIKeys))
	e.DELETE("/api-keys/:keyID", ex.sessionAuthorized(auth.PermissionAPIKeyManage, ex.handleRevokeAPIKey))

	e.POST("/order", ex.authorized(auth.PermissionOrderWrite, ex.handlePlaceOrder))
	e.GET("/users/:userID", ex.authorized(auth.PermissionAccountRead, ex.handleGetUser))
	e.GET("/users/:userID/accounts", ex.authorized(auth.PermissionAccountRead, ex.handleGetUserAccounts))
	e.POST(
		"/users/:userID/accounts/:currency/deposit",
		ex.authorized(auth.PermissionAccountDeposit, ex.handleDeposit),
	)
	e.POST("/users/:userID/deposits", ex.authorized(auth.PermissionAccountDeposit, ex.handleInitiateDeposit))
	e.POST(
		"/users/:userID/withdrawals",
		ex.authorized(auth.PermissionAccountWithdraw, ex.handleInitiateWithdrawal),
	)
	e.GET("/users/:userID/funding", ex.authorized(auth.PermissionAccountRead, ex.handleListFundingRequests))
	e.GET(
		"/users/:userID/funding/:requestID",
		ex.authorized(auth.PermissionAccountRead, ex.handleGetFundingRequest),
	)

	e.GET("/trades/:market", ex.handleGetTrades)
	e.GET("/order/:userID", ex.authorized(auth.PermissionOrderRead, ex.handleGetOrders))
	e.GET("/book/:market", ex.handleGetBook)
	e.GET("/book/:market/bid", ex.handleGetBestBid)
	e.GET("/book/:market/ask", ex.handleGetBestAsk)
	e.GET("/market/:market/snapshot", ex.handleMarketSnapshot)
	e.GET("/ws/market/:market", ex.handleMarketWebSocket)
	e.GET("/ws/private", ex.handlePrivateWebSocket)

	e.DELETE("/order/:id", ex.authorized(auth.PermissionOrderWrite, ex.cancelOrder))
}

func serverAddress() string {
	if addr := os.Getenv("EXCHANGE_ADDR"); addr != "" {
		return addr
	}
	return ":3002"
}

func envOrDefault(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func envBoolOrDefault(name string, fallback bool) bool {
	value := os.Getenv(name)
	if value == "" {
		return fallback
	}
	parsed, err := strconv.ParseBool(value)
	if err != nil {
		log.Fatalf("parse %s: %v", name, err)
	}
	return parsed
}

type User struct {
	ID         int64
	PrivateKey *ecdsa.PrivateKey
}

func NewUser(privKey string, id int64) *User {
	pk, err := crypto.HexToECDSA(privKey)
	if err != nil {
		panic(err)
	}

	return &User{
		ID:         id,
		PrivateKey: pk,
	}
}

func httpErrorHandler(err error, c echo.Context) {
	logrus.WithError(err).Error("request failed")
	if c.Response().Committed {
		return
	}

	status := http.StatusInternalServerError
	if httpError, ok := err.(*echo.HTTPError); ok {
		status = httpError.Code
	}
	if jsonErr := c.JSON(status, APIError{Error: err.Error()}); jsonErr != nil {
		logrus.WithError(jsonErr).Error("failed to write error response")
	}
}

type Exchange struct {
	Client *ethclient.Client
	mu     sync.RWMutex
	Users  map[int64]*User
	// Orders maps a user to his orders.
	Orders       map[int64][]UserOrder
	orderMarkets map[engine.OrderID]Market
	PrivateKey   *ecdsa.PrivateKey
	orderbooks   map[Market]*engine.Orderbook
	orderIDs     *engine.OrderIDSequencer
	users        *userservice.Service
	accounts     *account.Service
	authService  *auth.Service
	funding      *funding.Service
	runtime      *exchangeRuntime
	marketData   *marketdata.Aggregator
	privateData  *privatedata.Hub

	soakBypassAccounts bool
	soakUserStart      int64
	soakUserEnd        int64
	tradeCount         atomic.Uint64
	tradeQuantityBits  atomic.Uint64
}

func NewExchange(
	privateKey string,
	client *ethclient.Client,
	users *userservice.Service,
	accounts *account.Service,
	authService *auth.Service,
	publishers ...kafka.EventPublisher,
) (*Exchange, error) {
	if authService == nil {
		return nil, errors.New("gateway: auth service is required")
	}
	nodeID, err := sequencerNodeID()
	if err != nil {
		return nil, err
	}
	orderIDs, err := engine.NewOrderIDSequencer(nodeID)
	if err != nil {
		return nil, err
	}
	fundingService, err := funding.NewService(
		funding.NewMemoryStore(),
		accounts,
		custody.NewMock(),
	)
	if err != nil {
		return nil, err
	}
	privateData := privatedata.NewHub(privatedata.Options{})
	fundingService.SetObserver(&privateFundingObserver{
		hub:      privateData,
		accounts: accounts,
	})

	pk, err := crypto.HexToECDSA(privateKey)
	if err != nil {
		return nil, err
	}
	var tradePublisher kafka.EventPublisher
	if len(publishers) > 0 {
		tradePublisher = publishers[0]
	}
	orderbooks, runtime, err := openExchangeRuntime(orderIDs, accounts, tradePublisher, privateData)
	if err != nil {
		return nil, err
	}
	orders, orderMarkets := rebuildOrderIndexes(orderbooks)

	exchange := &Exchange{
		Client:       client,
		Users:        make(map[int64]*User),
		Orders:       orders,
		orderMarkets: orderMarkets,
		PrivateKey:   pk,
		orderbooks:   orderbooks,
		orderIDs:     orderIDs,
		users:        users,
		accounts:     accounts,
		authService:  authService,
		funding:      fundingService,
		runtime:      runtime,
		marketData:   runtime.marketData,
		privateData:  privateData,
	}
	if err := runtime.startIngest(exchangeDataDir(), exchange); err != nil {
		_ = runtime.close()
		return nil, err
	}
	configureSoakBypass(exchange)
	return exchange, nil
}

func (ex *Exchange) Close() error {
	ex.mu.Lock()
	if ex.runtime == nil {
		ex.mu.Unlock()
		return nil
	}
	runtime := ex.runtime
	ex.runtime = nil
	ex.mu.Unlock()
	return runtime.close()
}

func sequencerNodeID() (uint16, error) {
	value := os.Getenv("SEQUENCER_NODE_ID")
	if value == "" {
		return 0, nil
	}
	nodeID, err := strconv.ParseUint(value, 10, 16)
	if err != nil {
		return 0, fmt.Errorf("parse SEQUENCER_NODE_ID: %w", err)
	}
	if nodeID > engine.MaxOrderIDNodeID {
		return 0, fmt.Errorf("SEQUENCER_NODE_ID must be between 0 and %d", engine.MaxOrderIDNodeID)
	}
	return uint16(nodeID), nil
}

type GetOrdersResponse struct {
	Asks []Order
	Bids []Order
}

func (ex *Exchange) registerUser(pk string, userId int64) {
	user := NewUser(pk, userId)
	ex.Users[userId] = user

	logrus.WithFields(logrus.Fields{
		"id": userId,
	}).Info("new exchange user")
}

func (ex *Exchange) handleGetTrades(c echo.Context) error {
	market := Market(c.Param("market"))
	ob, ok := ex.orderbooks[market]
	if !ok {
		return c.JSON(http.StatusBadRequest, APIError{Error: "orderbook not found"})
	}

	return c.JSON(http.StatusOK, ob.TradesSnapshot())
}

func (ex *Exchange) handleGetOrders(c echo.Context) error {
	userIDStr := c.Param("userID")
	userID, err := strconv.Atoi(userIDStr)
	if err != nil {
		return err
	}
	principal, err := requestPrincipal(c)
	if err != nil {
		return err
	}
	if int64(userID) != principal.UserID {
		return c.JSON(http.StatusForbidden, APIError{Error: "user does not match authenticated identity"})
	}

	ex.mu.RLock()
	orderRefs := append([]UserOrder(nil), ex.Orders[int64(userID)]...)
	ex.mu.RUnlock()

	ordersResp := &GetOrdersResponse{
		Asks: []Order{},
		Bids: []Order{},
	}

	for _, orderRef := range orderRefs {
		ob, ok := ex.orderbooks[orderRef.Market]
		if !ok {
			continue
		}
		orderSnapshot, ok := ob.OpenOrder(orderRef.ID)
		if !ok {
			continue
		}

		order := Order{
			ID:        orderSnapshot.ID,
			UserID:    orderSnapshot.UserID,
			Price:     orderSnapshot.Price,
			Size:      orderSnapshot.Size,
			Timestamp: orderSnapshot.Timestamp,
			Bid:       orderSnapshot.Bid,
		}

		if order.Bid {
			ordersResp.Bids = append(ordersResp.Bids, order)
		} else {
			ordersResp.Asks = append(ordersResp.Asks, order)
		}
	}

	return c.JSON(http.StatusOK, ordersResp)
}

func (ex *Exchange) handleGetBook(c echo.Context) error {
	market := Market(c.Param("market"))
	ob, ok := ex.orderbooks[market]
	if !ok {
		return c.JSON(http.StatusBadRequest, map[string]any{"msg": "market not found"})
	}

	orderbookData := OrderbookData{
		TotalBidVolume: ob.BidTotalVolume(),
		TotalAskVolume: ob.AskTotalVolume(),
		Asks:           []*Order{},
		Bids:           []*Order{},
	}

	for _, limit := range ob.Asks() {
		for _, order := range limit.Orders {
			o := Order{
				UserID:    order.UserID,
				ID:        order.ID,
				Price:     limit.Price,
				Size:      order.Size,
				Bid:       order.Bid,
				Timestamp: order.Timestamp,
			}
			orderbookData.Asks = append(orderbookData.Asks, &o)
		}
	}

	for _, limit := range ob.Bids() {
		for _, order := range limit.Orders {
			o := Order{
				UserID:    order.UserID,
				ID:        order.ID,
				Price:     limit.Price,
				Size:      order.Size,
				Bid:       order.Bid,
				Timestamp: order.Timestamp,
			}
			orderbookData.Bids = append(orderbookData.Bids, &o)
		}
	}

	return c.JSON(http.StatusOK, orderbookData)
}

type PriceResponse struct {
	Price float64
}

func (ex *Exchange) handleGetBestBid(c echo.Context) error {
	var (
		market = Market(c.Param("market"))
		ob     = ex.orderbooks[market]
		order  = Order{}
	)

	if len(ob.Bids()) == 0 {
		return c.JSON(http.StatusOK, order)
	}

	bestLimit := ob.Bids()[0]
	bestOrder := bestLimit.Orders[0]

	order.Price = bestLimit.Price
	order.UserID = bestOrder.UserID

	return c.JSON(http.StatusOK, order)
}

func (ex *Exchange) handleGetBestAsk(c echo.Context) error {
	var (
		market = Market(c.Param("market"))
		ob     = ex.orderbooks[market]
		order  = Order{}
	)

	if len(ob.Asks()) == 0 {
		return c.JSON(http.StatusOK, order)
	}

	bestLimit := ob.Asks()[0]
	bestOrder := bestLimit.Orders[0]

	order.Price = bestLimit.Price
	order.UserID = bestOrder.UserID

	return c.JSON(http.StatusOK, order)
}

func (ex *Exchange) cancelOrder(c echo.Context) error {
	idStr := c.Param("id")
	id, err := engine.ParseOrderID(idStr)
	if err != nil {
		return c.JSON(http.StatusBadRequest, APIError{Error: err.Error()})
	}
	principal, err := requestPrincipal(c)
	if err != nil {
		return err
	}
	userID := principal.UserID
	if rawUserID := c.QueryParam("userID"); rawUserID != "" {
		requestedUserID, parseErr := parsePositiveID(rawUserID)
		if parseErr != nil {
			return c.JSON(http.StatusBadRequest, APIError{Error: "invalid userID"})
		}
		if requestedUserID != userID {
			return c.JSON(http.StatusForbidden, APIError{Error: "user does not match authenticated identity"})
		}
	}
	if ex.runtime == nil || ex.runtime.sequencer == nil {
		return c.JSON(http.StatusServiceUnavailable, APIError{Error: "matching sequencer unavailable"})
	}
	market, ownerID, ok := ex.orderMarket(id)
	if !ok {
		return c.JSON(http.StatusNotFound, APIError{Error: "order not found"})
	}
	if ownerID != userID {
		return c.JSON(http.StatusForbidden, APIError{Error: "order does not belong to user"})
	}

	_, err = ex.runtime.sequencer.Submit(c.Request().Context(), command.Command{
		Kind:    command.KindCancel,
		Market:  string(market),
		OrderID: id,
		UserID:  ownerID,
	})
	if err != nil {
		return c.JSON(sequencerHTTPStatus(err), APIError{Error: err.Error()})
	}

	released, err := ex.releaseOrderReservation(c.Request().Context(), orderReservationID(id))
	if err != nil {
		logrus.WithError(err).WithField("orderID", id).Error("order canceled but reservation release failed")
		return c.JSON(http.StatusInternalServerError, APIError{Error: "order canceled but reservation release failed"})
	}

	ex.mu.Lock()
	delete(ex.orderMarkets, id)
	if ownerID != 0 {
		orders := ex.Orders[ownerID]
		filtered := orders[:0]
		for _, order := range orders {
			if order.ID != id {
				filtered = append(filtered, order)
			}
		}
		ex.Orders[ownerID] = filtered
	}
	ex.mu.Unlock()

	logrus.WithFields(logrus.Fields{
		"orderID":  id,
		"userID":   userID,
		"released": released,
	}).Info("order canceled")

	return c.JSON(http.StatusOK, map[string]any{
		"OrderID":  id,
		"Released": strconv.FormatInt(int64(released), 10),
	})
}

func (ex *Exchange) orderMarket(id engine.OrderID) (Market, int64, bool) {
	ex.mu.RLock()
	market, ok := ex.orderMarkets[id]
	ex.mu.RUnlock()
	if ok {
		if book := ex.orderbooks[market]; book != nil {
			if snapshot, found := book.OpenOrder(id); found {
				return market, snapshot.UserID, true
			}
		}
	}
	for market, book := range ex.orderbooks {
		if snapshot, found := book.OpenOrder(id); found {
			return market, snapshot.UserID, true
		}
	}
	return "", 0, false
}

type PlaceOrderResponse struct {
	OrderID engine.OrderID
}

func (ex *Exchange) handlePlaceOrder(c echo.Context) error {
	var placeOrderData PlaceOrderRequest
	if err := json.NewDecoder(c.Request().Body).Decode(&placeOrderData); err != nil {
		return err
	}
	principal, err := requestPrincipal(c)
	if err != nil {
		return err
	}
	if placeOrderData.UserID != 0 && placeOrderData.UserID != principal.UserID {
		return c.JSON(http.StatusForbidden, APIError{Error: "user does not match authenticated identity"})
	}
	placeOrderData.UserID = principal.UserID
	if ex.runtime == nil || ex.runtime.sequencer == nil {
		return c.JSON(http.StatusServiceUnavailable, APIError{Error: "matching sequencer unavailable"})
	}

	if placeOrderData.Type != LimitOrder && placeOrderData.Type != MarketOrder {
		return c.JSON(http.StatusBadRequest, APIError{Error: "invalid order type"})
	}
	if placeOrderData.Size <= 0 {
		return c.JSON(http.StatusBadRequest, APIError{Error: "order size must be positive"})
	}
	if placeOrderData.Type == LimitOrder && placeOrderData.Price <= 0 {
		return c.JSON(http.StatusBadRequest, APIError{Error: "limit price must be positive"})
	}
	if placeOrderData.ProtectionPrice < 0 ||
		math.IsNaN(placeOrderData.ProtectionPrice) ||
		math.IsInf(placeOrderData.ProtectionPrice, 0) {
		return c.JSON(http.StatusBadRequest, APIError{Error: "protection price must be finite and positive"})
	}

	market := Market(placeOrderData.Market)
	orderbook, ok := ex.orderbooks[market]
	if !ok {
		return c.JSON(http.StatusBadRequest, APIError{Error: "market not found"})
	}
	quantityUnit, err := engineOrderQuantityUnit(placeOrderData.QuantityUnit)
	if err != nil {
		return c.JSON(http.StatusBadRequest, APIError{Error: err.Error()})
	}
	if quantityUnit == engine.QuantityUnitQuote &&
		(placeOrderData.Type != MarketOrder || !placeOrderData.Bid) {
		return c.JSON(http.StatusBadRequest, APIError{Error: "quote quantity is only supported for market buys"})
	}
	timeInForce, err := engineOrderTimeInForce(placeOrderData.Type, placeOrderData.TimeInForce)
	if err != nil {
		return c.JSON(http.StatusBadRequest, APIError{Error: err.Error()})
	}
	rules := orderbook.MarketRules()
	if placeOrderData.Type == LimitOrder {
		if err := rules.ValidatePrice(placeOrderData.Price); err != nil {
			return c.JSON(http.StatusBadRequest, APIError{Error: err.Error()})
		}
		if err := rules.ValidateBaseQuantity(placeOrderData.Size); err != nil {
			return c.JSON(http.StatusBadRequest, APIError{Error: err.Error()})
		}
	} else if quantityUnit == engine.QuantityUnitQuote {
		if err := rules.ValidateQuoteQuantity(placeOrderData.Size); err != nil {
			return c.JSON(http.StatusBadRequest, APIError{Error: err.Error()})
		}
	} else if err := rules.ValidateBaseQuantity(placeOrderData.Size); err != nil {
		return c.JSON(http.StatusBadRequest, APIError{Error: err.Error()})
	}
	orderID, err := ex.orderIDs.NextOrderID()
	if err != nil {
		return c.JSON(http.StatusServiceUnavailable, APIError{Error: err.Error()})
	}
	protectionPrice := 0.0
	if placeOrderData.Type == MarketOrder {
		protectionPrice = resolvedMarketProtection(
			orderbook,
			placeOrderData.Bid,
			placeOrderData.ProtectionPrice,
		)
		if protectionPrice > 0 {
			if err := rules.ValidatePrice(protectionPrice); err != nil {
				return c.JSON(http.StatusBadRequest, APIError{Error: "invalid protection price"})
			}
		}
	}
	orderSpec := engine.OrderSpec{
		ID:              orderID,
		UserID:          placeOrderData.UserID,
		Size:            placeOrderData.Size,
		Bid:             placeOrderData.Bid,
		Type:            engineOrderType(placeOrderData.Type),
		QuantityUnit:    quantityUnit,
		TimeInForce:     timeInForce,
		ProtectionPrice: protectionPrice,
	}

	reservationID, err := ex.reserveOrderFunds(
		c.Request().Context(),
		market,
		placeOrderData.Type,
		placeOrderData.Price,
		orderSpec,
		orderbook,
	)
	if err != nil {
		return c.JSON(accountHTTPStatus(err), APIError{Error: err.Error()})
	}

	kind := command.KindPlaceMarket
	if placeOrderData.Type == LimitOrder {
		kind = command.KindPlaceLimit
	}
	result, err := ex.runtime.sequencer.Submit(c.Request().Context(), command.Command{
		Kind:            kind,
		Market:          string(market),
		OrderID:         orderID,
		UserID:          placeOrderData.UserID,
		Size:            placeOrderData.Size,
		Price:           placeOrderData.Price,
		ProtectionPrice: protectionPrice,
		Bid:             placeOrderData.Bid,
		QuantityUnit:    quantityUnit,
		TimeInForce:     timeInForce,
	})
	if err != nil {
		ex.releaseReservationAfterFailure(c.Request().Context(), reservationID)
		return c.JSON(sequencerHTTPStatus(err), APIError{Error: err.Error()})
	}
	if kind == command.KindPlaceLimit {
		if _, open := orderbook.OpenOrder(orderID); open {
			ex.mu.Lock()
			ex.Orders[placeOrderData.UserID] = append(
				ex.Orders[placeOrderData.UserID],
				UserOrder{Market: market, ID: orderID},
			)
			ex.orderMarkets[orderID] = market
			ex.mu.Unlock()
		}
	}
	if err := ex.handleMatches(c.Request().Context(), market, result.Trades); err != nil {
		return c.JSON(http.StatusInternalServerError, APIError{Error: err.Error()})
	}
	if kind == command.KindPlaceMarket {
		if _, err := ex.releaseOrderReservation(c.Request().Context(), reservationID); err != nil &&
			!errors.Is(err, account.ErrReservationNotFound) {
			return c.JSON(http.StatusInternalServerError, APIError{Error: err.Error()})
		}
	}
	if len(result.Trades) > 0 {
		totalSize := 0.0
		sumNotional := 0.0
		for _, trade := range result.Trades {
			totalSize += trade.Size
			sumNotional += trade.Price * trade.Size
		}
		logrus.WithFields(logrus.Fields{
			"market":   market,
			"walIndex": result.Index,
			"size":     totalSize,
			"avgPrice": sumNotional / totalSize,
		}).Info("order matched")
	}

	resp := &PlaceOrderResponse{
		OrderID: orderID,
	}

	return c.JSON(200, resp)
}

func (ex *Exchange) handleMatches(ctx context.Context, market Market, trades []engine.TradeEvent) error {
	ex.recordTrades(trades)
	for _, trade := range trades {
		assets, err := assetsForMarket(market)
		if err != nil {
			return err
		}
		baseAmount, err := scaledValue(trade.Size, assets.BaseScale)
		if err != nil {
			return err
		}
		quoteAmount, err := scaledProduct(trade.Price, trade.Size, assets.QuoteScale)
		if err != nil {
			return err
		}
		if err := ex.accounts.SettleTrade(ctx, account.TradeSettlement{
			Reference:               tradeSettlementReference(market, trade),
			BuyerUserID:             trade.BidOrder.UserID,
			SellerUserID:            trade.AskOrder.UserID,
			BuyerQuoteReservationID: orderReservationID(trade.BidOrder.ID),
			SellerBaseReservationID: orderReservationID(trade.AskOrder.ID),
			BaseCurrency:            assets.Base,
			QuoteCurrency:           assets.Quote,
			BaseAmount:              baseAmount,
			QuoteAmount:             quoteAmount,
		}); err != nil {
			return fmt.Errorf("settle trade: %w", err)
		}

		if trade.AskOrder.Status == engine.OrderStatusFilled {
			if _, err := ex.releaseOrderReservation(ctx, orderReservationID(trade.AskOrder.ID)); err != nil {
				return fmt.Errorf("release filled ask reservation: %w", err)
			}
		}
		if trade.BidOrder.Status == engine.OrderStatusFilled {
			if _, err := ex.releaseOrderReservation(ctx, orderReservationID(trade.BidOrder.ID)); err != nil {
				return fmt.Errorf("release filled bid reservation: %w", err)
			}
		}
		if trade.AskOrder.Status == engine.OrderStatusFilled {
			ex.removeUserOrderReference(trade.AskOrder.ID, trade.AskOrder.UserID)
		}
		if trade.BidOrder.Status == engine.OrderStatusFilled {
			ex.removeUserOrderReference(trade.BidOrder.ID, trade.BidOrder.UserID)
		}

		// Account settlement is authoritative. Legacy Ganache transfers only run
		// when both sides are pre-registered demo wallets.
		fromUser, ok := ex.Users[trade.AskOrder.UserID]
		if !ok {
			continue
		}

		toUser, ok := ex.Users[trade.BidOrder.UserID]
		if !ok {
			continue
		}
		toAddresss := crypto.PubkeyToAddress(toUser.PrivateKey.PublicKey)

		// this is only used for the fees
		// exchangePubKey := ex.PrivateKey.Public()
		// publicKeyECDSA, ok := exchangePubKey.(*ecdsa.PublicKey)
		// if !ok {
		// 	return fmt.Errorf("error casting public key to ECDSA")
		// }

		amount := big.NewInt(int64(trade.Size))
		transferETH(ex.Client, fromUser.PrivateKey, toAddresss, amount)
	}

	return nil
}

func (ex *Exchange) removeUserOrderReference(orderID engine.OrderID, userID int64) {
	ex.mu.Lock()
	defer ex.mu.Unlock()

	delete(ex.orderMarkets, orderID)
	orders := ex.Orders[userID]
	filtered := orders[:0]
	for _, order := range orders {
		if order.ID != orderID {
			filtered = append(filtered, order)
		}
	}
	ex.Orders[userID] = filtered
}

func transferETH(client *ethclient.Client, fromPrivKey *ecdsa.PrivateKey, to common.Address, amount *big.Int) error {
	ctx := context.Background()
	publicKey := fromPrivKey.Public()
	publicKeyECDSA, ok := publicKey.(*ecdsa.PublicKey)
	if !ok {
		return fmt.Errorf("error casting public key to ECDSA")
	}

	fromAddress := crypto.PubkeyToAddress(*publicKeyECDSA)
	nonce, err := client.PendingNonceAt(ctx, fromAddress)
	if err != nil {
		return err
	}

	gasLimit := uint64(21000)
	gasPrice, err := client.SuggestGasPrice(ctx)
	if err != nil {
		log.Fatal(err)
	}

	tx := types.NewTransaction(nonce, to, amount, gasLimit, gasPrice, nil)

	chainID := big.NewInt(1337)
	signedTx, err := types.SignTx(tx, types.NewEIP155Signer(chainID), fromPrivKey)
	if err != nil {
		return err
	}

	return client.SendTransaction(ctx, signedTx)
}
