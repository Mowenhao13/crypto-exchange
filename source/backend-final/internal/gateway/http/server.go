package httpapi

import (
	"context"
	"crypto/ecdsa"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math/big"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/auth"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/custody"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/fixedpoint"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/funding"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/marketdata"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/messaging/kafka"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/observability"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/command"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/privatedata"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/sequencer"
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
		Size            string `json:"size"`
		Price           string `json:"price"`
		ProtectionPrice string `json:"protection_price"`
		QuantityUnit    string `json:"quantity_unit"`
		TimeInForce     string `json:"time_in_force"`
		Market          Market `json:"market"`
	}

	Order struct {
		UserID       int64
		ID           engine.OrderID
		Price        string
		PriceTicks   string
		Size         string
		QtyLots      string
		PriceScale   uint8
		QtyScale     uint8
		QuoteScale   uint8
		ScaleVersion uint32
		Bid          bool
		Timestamp    int64
	}

	OrderbookData struct {
		TotalBidVolume string
		TotalAskVolume string
		TotalBidLots   string
		TotalAskLots   string
		PriceScale     uint8
		QtyScale       uint8
		QuoteScale     uint8
		ScaleVersion   uint32
		Asks           []*Order
		Bids           []*Order
	}

	PublicTrade struct {
		TradeID      uint64
		Market       Market
		Price        string
		PriceTicks   string
		Qty          string
		QtyLots      string
		QuoteQty     string
		QuoteUnits   string
		PriceScale   uint8
		QtyScale     uint8
		QuoteScale   uint8
		ScaleVersion uint32
		AggressorBid bool
		Timestamp    int64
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
	accountSequencerReady chan<- struct{},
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
	if accountSequencerReady != nil {
		accountSequencerReady <- struct{}{}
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

func (r *PlaceOrderRequest) UnmarshalJSON(data []byte) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	var request PlaceOrderRequest
	if err := decodeJSONField(fields, &request.UserID, "userID", "user_id"); err != nil {
		return fmt.Errorf("user_id: %w", err)
	}
	if err := decodeJSONField(fields, &request.Type, "type"); err != nil {
		return fmt.Errorf("type: %w", err)
	}
	if err := decodeJSONField(fields, &request.Bid, "bid"); err != nil {
		return fmt.Errorf("bid: %w", err)
	}
	if err := decodeJSONField(fields, &request.QuantityUnit, "quantityUnit", "quantity_unit"); err != nil {
		return fmt.Errorf("quantity_unit: %w", err)
	}
	if err := decodeJSONField(fields, &request.TimeInForce, "timeInForce", "time_in_force"); err != nil {
		return fmt.Errorf("time_in_force: %w", err)
	}
	if err := decodeJSONField(fields, &request.Market, "market"); err != nil {
		return fmt.Errorf("market: %w", err)
	}
	size, err := decimalJSONValue(jsonField(fields, "size"))
	if err != nil {
		return fmt.Errorf("size: %w", err)
	}
	price, err := decimalJSONValue(jsonField(fields, "price"))
	if err != nil {
		return fmt.Errorf("price: %w", err)
	}
	protectionPrice, err := decimalJSONValue(jsonField(fields, "protectionPrice", "protection_price"))
	if err != nil {
		return fmt.Errorf("protection_price: %w", err)
	}
	request.Size = size
	request.Price = price
	request.ProtectionPrice = protectionPrice
	*r = request
	return nil
}

func decodeJSONField(fields map[string]json.RawMessage, target any, names ...string) error {
	raw := jsonField(fields, names...)
	if len(raw) == 0 {
		return nil
	}
	return json.Unmarshal(raw, target)
}

func jsonField(fields map[string]json.RawMessage, names ...string) json.RawMessage {
	for key, raw := range fields {
		normalizedKey := normalizeJSONField(key)
		for _, name := range names {
			if normalizedKey == normalizeJSONField(name) {
				return raw
			}
		}
	}
	return nil
}

func normalizeJSONField(value string) string {
	return strings.Map(func(char rune) rune {
		switch char {
		case '_', '-':
			return -1
		default:
			return char
		}
	}, strings.ToLower(value))
}

func decimalJSONValue(raw json.RawMessage) (string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return "", nil
	}
	if raw[0] == '"' {
		var value string
		if err := json.Unmarshal(raw, &value); err != nil {
			return "", err
		}
		return value, nil
	}
	var number json.Number
	if err := json.Unmarshal(raw, &number); err != nil {
		return "", err
	}
	return number.String(), nil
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
	Client      *ethclient.Client
	mu          sync.RWMutex
	Users       map[int64]*User
	orderIndex  *orderIndex
	PrivateKey  *ecdsa.PrivateKey
	orderbooks  map[Market]*engine.Orderbook
	orderIDs    *engine.OrderIDSequencer
	users       *userservice.Service
	accounts    *account.Service
	authService *auth.Service
	funding     *funding.Service
	runtime     *exchangeRuntime
	marketData  *marketdata.Aggregator
	privateData *privatedata.Hub

	batchPoolMu  sync.Mutex
	batchPool    *batchExecutor
	batchPoolErr error

	accountCacheMu sync.Mutex
	ensuredAssets  map[int64]map[string]struct{}

	tradeCount        atomic.Uint64
	tradeQuantityLots atomic.Int64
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
	var privateData *privatedata.Hub
	if envBoolOrDefault("EXCHANGE_PRIVATE_DATA_ENABLED", true) {
		privateData = privatedata.NewHub(privatedata.Options{})
		fundingService.SetObserver(&privateFundingObserver{
			hub:      privateData,
			accounts: accounts,
		})
	}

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
	orderIndex := rebuildOrderIndexes(orderbooks)

	exchange := &Exchange{
		Client:        client,
		Users:         make(map[int64]*User),
		orderIndex:    orderIndex,
		PrivateKey:    pk,
		orderbooks:    orderbooks,
		orderIDs:      orderIDs,
		users:         users,
		accounts:      accounts,
		authService:   authService,
		funding:       fundingService,
		runtime:       runtime,
		marketData:    runtime.marketData,
		privateData:   privateData,
		ensuredAssets: make(map[int64]map[string]struct{}),
	}
	if err := runtime.startIngest(exchangeDataDir(), exchange); err != nil {
		_ = runtime.close()
		return nil, err
	}
	return exchange, nil
}

func (ex *Exchange) Close() error {
	ex.batchPoolMu.Lock()
	batchPool := ex.batchPool
	ex.batchPool = nil
	ex.batchPoolMu.Unlock()
	if batchPool != nil {
		batchPool.close()
	}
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

func (ex *Exchange) ensureBatchPool() (*batchExecutor, error) {
	ex.batchPoolMu.Lock()
	defer ex.batchPoolMu.Unlock()
	if ex.batchPool != nil || ex.batchPoolErr != nil {
		return ex.batchPool, ex.batchPoolErr
	}
	config, err := batchPoolConfigFromEnv()
	if err != nil {
		ex.batchPoolErr = err
		return nil, err
	}
	ex.batchPool = newBatchExecutor(config)
	return ex.batchPool, nil
}

func (ex *Exchange) batchPoolSnapshot() batchPoolStats {
	ex.batchPoolMu.Lock()
	defer ex.batchPoolMu.Unlock()
	if ex.batchPool == nil {
		return batchPoolStats{}
	}
	return ex.batchPool.stats()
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

	rules := ob.MarketRules()
	trades := ob.TradesSnapshot()
	response := make([]PublicTrade, len(trades))
	for i, trade := range trades {
		response[i] = publicTradeResponse(market, trade, rules)
	}
	return c.JSON(http.StatusOK, response)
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

	orderRefs := ex.orderIndex.UserOrders(int64(userID))
	sort.Slice(orderRefs, func(i, j int) bool {
		return orderRefs[i].ID < orderRefs[j].ID
	})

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

		order := orderResponse(orderSnapshot, ob.MarketRules())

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

	rules := ob.MarketRules()
	orderbookData := OrderbookData{
		TotalBidVolume: fixedpoint.FormatInt64(int64(ob.BidTotalVolume()), rules.QtyScale),
		TotalAskVolume: fixedpoint.FormatInt64(int64(ob.AskTotalVolume()), rules.QtyScale),
		TotalBidLots:   strconv.FormatInt(int64(ob.BidTotalVolume()), 10),
		TotalAskLots:   strconv.FormatInt(int64(ob.AskTotalVolume()), 10),
		PriceScale:     rules.PriceScale,
		QtyScale:       rules.QtyScale,
		QuoteScale:     rules.QuoteScale,
		ScaleVersion:   rules.ScaleVersion,
		Asks:           []*Order{},
		Bids:           []*Order{},
	}

	for _, limit := range ob.Asks() {
		for _, order := range limit.Orders {
			o := orderResponse(order, rules)
			orderbookData.Asks = append(orderbookData.Asks, &o)
		}
	}

	for _, limit := range ob.Bids() {
		for _, order := range limit.Orders {
			o := orderResponse(order, rules)
			orderbookData.Bids = append(orderbookData.Bids, &o)
		}
	}

	return c.JSON(http.StatusOK, orderbookData)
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

	order = orderResponse(bestOrder, ob.MarketRules())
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

	order = orderResponse(bestOrder, ob.MarketRules())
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

	cancelCommand := command.Command{
		Kind:    command.KindCancel,
		Market:  string(market),
		OrderID: id,
		UserID:  ownerID,
	}
	if ex.runtime.unifiedCommandWAL {
		batchResults, submitErr := ex.runtime.sequencer.SubmitTransactions(
			c.Request().Context(),
			[]command.Transaction{{Command: cancelCommand}},
		)
		if submitErr == nil && len(batchResults) == 1 {
			err = batchResults[0].Err
		} else {
			err = submitErr
		}
	} else {
		_, err = ex.runtime.sequencer.Submit(c.Request().Context(), cancelCommand)
	}
	if err != nil {
		return c.JSON(sequencerHTTPStatus(err), APIError{Error: err.Error()})
	}

	var released account.Amount
	if !ex.runtime.unifiedCommandWAL {
		released, err = ex.releaseOrderReservation(c.Request().Context(), orderReservationID(id))
		if err != nil {
			logrus.WithError(err).WithField("orderID", id).Error("order canceled but reservation release failed")
			return c.JSON(http.StatusInternalServerError, APIError{Error: "order canceled but reservation release failed"})
		}
	}

	ex.orderIndex.Remove(id, ownerID)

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
	market, ownerID, ok := ex.orderIndex.Lookup(id)
	if !ok {
		return "", 0, false
	}
	if book := ex.orderbooks[market]; book != nil {
		if _, found := book.OpenOrder(id); found {
			return market, ownerID, true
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

	market := Market(placeOrderData.Market)
	orderbook, ok := ex.orderbooks[market]
	if !ok {
		return c.JSON(http.StatusBadRequest, APIError{Error: "market not found"})
	}
	quantityUnit, err := engineOrderQuantityUnit(placeOrderData.QuantityUnit)
	if err != nil {
		return c.JSON(http.StatusBadRequest, APIError{Error: err.Error()})
	}
	rules := orderbook.MarketRules()
	quantityScale := rules.QtyScale
	if quantityUnit == engine.QuantityUnitQuote {
		quantityScale = rules.QuoteScale
	}
	sizeTicks, err := fixedpoint.ParseInt64(placeOrderData.Size, quantityScale)
	if err != nil || sizeTicks <= 0 {
		return c.JSON(http.StatusBadRequest, APIError{Error: "order size must be a positive decimal"})
	}
	if quantityUnit == engine.QuantityUnitQuote &&
		(placeOrderData.Type != MarketOrder || !placeOrderData.Bid) {
		return c.JSON(http.StatusBadRequest, APIError{Error: "quote quantity is only supported for market buys"})
	}
	timeInForce, err := engineOrderTimeInForce(placeOrderData.Type, placeOrderData.TimeInForce)
	if err != nil {
		return c.JSON(http.StatusBadRequest, APIError{Error: err.Error()})
	}
	var priceTicks engine.PriceTicks
	if placeOrderData.Type == LimitOrder {
		parsed, err := fixedpoint.ParseInt64(placeOrderData.Price, rules.PriceScale)
		if err != nil {
			return c.JSON(http.StatusBadRequest, APIError{Error: "limit price must be a positive decimal"})
		}
		priceTicks = engine.PriceTicks(parsed)
		if err := rules.ValidatePrice(priceTicks); err != nil {
			return c.JSON(http.StatusBadRequest, APIError{Error: err.Error()})
		}
		if err := rules.ValidateBaseQuantity(engine.QtyLots(sizeTicks)); err != nil {
			return c.JSON(http.StatusBadRequest, APIError{Error: err.Error()})
		}
	} else if quantityUnit == engine.QuantityUnitQuote {
		if err := rules.ValidateQuoteQuantity(engine.QuoteUnits(sizeTicks)); err != nil {
			return c.JSON(http.StatusBadRequest, APIError{Error: err.Error()})
		}
	} else if err := rules.ValidateBaseQuantity(engine.QtyLots(sizeTicks)); err != nil {
		return c.JSON(http.StatusBadRequest, APIError{Error: err.Error()})
	}
	orderID, err := ex.orderIDs.NextOrderID()
	if err != nil {
		return c.JSON(http.StatusServiceUnavailable, APIError{Error: err.Error()})
	}
	var protectionPrice engine.PriceTicks
	if placeOrderData.Type == MarketOrder {
		if strings.TrimSpace(placeOrderData.ProtectionPrice) != "" {
			parsed, err := fixedpoint.ParseInt64(placeOrderData.ProtectionPrice, rules.PriceScale)
			if err != nil || parsed < 0 {
				return c.JSON(
					http.StatusBadRequest,
					APIError{Error: "protection price must be a non-negative decimal"},
				)
			}
			protectionPrice = engine.PriceTicks(parsed)
		}
		protectionPrice = resolvedMarketProtection(
			orderbook,
			placeOrderData.Bid,
			protectionPrice,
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
		Size:            engine.QtyLots(sizeTicks),
		Bid:             placeOrderData.Bid,
		Type:            engineOrderType(placeOrderData.Type),
		QuantityUnit:    quantityUnit,
		TimeInForce:     timeInForce,
		ProtectionPrice: protectionPrice,
		PriceScale:      rules.PriceScale,
		QtyScale:        rules.QtyScale,
		QuoteScale:      rules.QuoteScale,
		ScaleVersion:    rules.ScaleVersion,
	}

	kind := command.KindPlaceMarket
	if placeOrderData.Type == LimitOrder {
		kind = command.KindPlaceLimit
	}
	cmd := command.Command{
		Kind:            kind,
		Market:          string(market),
		OrderID:         orderID,
		UserID:          placeOrderData.UserID,
		Size:            engine.QtyLots(sizeTicks),
		Price:           priceTicks,
		ProtectionPrice: protectionPrice,
		Bid:             placeOrderData.Bid,
		QuantityUnit:    quantityUnit,
		TimeInForce:     timeInForce,
		PriceScale:      rules.PriceScale,
		QtyScale:        rules.QtyScale,
		QuoteScale:      rules.QuoteScale,
		ScaleVersion:    rules.ScaleVersion,
	}
	unified := ex.runtime != nil && ex.runtime.unifiedCommandWAL
	reservationID := ""
	transaction := command.Transaction{Command: cmd}
	if unified {
		plan, planErr := prepareOrderReservation(
			market,
			placeOrderData.Type,
			priceTicks,
			orderSpec,
			orderbook,
		)
		if planErr != nil {
			return c.JSON(accountHTTPStatus(planErr), APIError{Error: planErr.Error()})
		}
		reservationID = plan.reservationID
		transaction.Reservation = &command.ReservationEffect{
			ReservationID: plan.reservationID,
			UserID:        plan.userID,
			Currency:      plan.currency,
			Amount:        int64(plan.amount),
			CreatedAt:     time.Now().UnixMilli(),
		}
	} else {
		reservationID, err = ex.reserveOrderFunds(
			c.Request().Context(),
			market,
			placeOrderData.Type,
			priceTicks,
			orderSpec,
			orderbook,
		)
		if err != nil {
			return c.JSON(accountHTTPStatus(err), APIError{Error: err.Error()})
		}
	}
	var result sequencer.Result
	if unified {
		batchResults, submitErr := ex.runtime.sequencer.SubmitTransactions(
			c.Request().Context(),
			[]command.Transaction{transaction},
		)
		if submitErr == nil && len(batchResults) == 1 {
			result, err = batchResults[0].Result, batchResults[0].Err
		} else {
			err = submitErr
		}
	} else {
		result, err = ex.runtime.sequencer.Submit(c.Request().Context(), cmd)
	}
	if err != nil {
		if !unified {
			ex.releaseReservationAfterFailure(c.Request().Context(), reservationID)
		}
		return c.JSON(sequencerHTTPStatus(err), APIError{Error: err.Error()})
	}
	if kind == command.KindPlaceLimit {
		if _, open := orderbook.OpenOrder(orderID); open {
			ex.orderIndex.Add(orderID, placeOrderData.UserID, market)
		}
	}
	if err := ex.handleMatches(c.Request().Context(), market, result.Trades); err != nil {
		return c.JSON(http.StatusInternalServerError, APIError{Error: err.Error()})
	}
	if kind == command.KindPlaceMarket && !unified {
		if _, err := ex.releaseOrderReservation(c.Request().Context(), reservationID); err != nil &&
			!errors.Is(err, account.ErrReservationNotFound) {
			return c.JSON(http.StatusInternalServerError, APIError{Error: err.Error()})
		}
	}
	if len(result.Trades) > 0 {
		var totalSize engine.QtyLots
		var totalQuote engine.QuoteUnits
		for _, trade := range result.Trades {
			totalSize += trade.Size
			totalQuote += trade.QuoteUnits
		}
		logrus.WithFields(logrus.Fields{
			"market":   market,
			"walIndex": result.Index,
			"qty_lots": totalSize,
			"quote":    totalQuote,
		}).Info("order matched")
	}

	resp := &PlaceOrderResponse{
		OrderID: orderID,
	}

	return c.JSON(200, resp)
}

func (ex *Exchange) handleMatches(ctx context.Context, market Market, trades []engine.TradeEvent) error {
	if len(trades) == 0 {
		return nil
	}
	return ex.handleMatchBatch(ctx, map[Market][]engine.TradeEvent{market: trades})
}

func (ex *Exchange) handleMatchBatch(
	ctx context.Context,
	tradesByMarket map[Market][]engine.TradeEvent,
) error {
	allTrades := make([]engine.TradeEvent, 0)
	for _, trades := range tradesByMarket {
		allTrades = append(allTrades, trades...)
	}
	if len(allTrades) == 0 {
		return nil
	}
	ex.recordTrades(allTrades)
	if ex.runtime != nil && ex.runtime.unifiedCommandWAL {
		ex.finalizeAsyncMatchedOrders(allTrades)
		return nil
	}
	if ex.runtime != nil && ex.runtime.asyncClearing {
		ex.finalizeAsyncMatchedOrders(allTrades)
		return nil
	}
	settlementCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	settlements := make([]account.TradeSettlement, 0, len(allTrades))
	settlementTrades := make([]engine.TradeEvent, 0, len(allTrades))
	references := make([]string, 0, len(allTrades))
	for market, trades := range tradesByMarket {
		for _, trade := range trades {
			assets, err := assetsForMarket(market)
			if err != nil {
				return err
			}
			baseAmount, err := scaledQuantity(trade.Size, assets.Rules.QtyScale, assets.BaseScale)
			if err != nil {
				return err
			}
			quoteAmount, err := scaledQuoteQuantity(
				engine.QtyLots(trade.QuoteUnits),
				assets.Rules.QuoteScale,
				assets.QuoteScale,
			)
			if err != nil {
				return err
			}
			reference := tradeSettlementReference(market, trade)
			settlements = append(settlements, account.TradeSettlement{
				Reference:               reference,
				BuyerUserID:             trade.BidOrder.UserID,
				SellerUserID:            trade.AskOrder.UserID,
				BuyerQuoteReservationID: orderReservationID(trade.BidOrder.ID),
				SellerBaseReservationID: orderReservationID(trade.AskOrder.ID),
				BaseCurrency:            assets.Base,
				QuoteCurrency:           assets.Quote,
				BaseAmount:              baseAmount,
				QuoteAmount:             quoteAmount,
			})
			settlementTrades = append(settlementTrades, trade)
			references = append(references, reference)
		}
	}
	if err := ex.accounts.SettleTrades(settlementCtx, settlements); err != nil {
		return fmt.Errorf("settle trades: %w", err)
	}
	for i, trade := range settlementTrades {
		reference := references[i]
		if ex.runtime != nil {
			ex.runtime.settledTrades.mark(reference)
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

func (ex *Exchange) finalizeAsyncMatchedOrders(trades []engine.TradeEvent) {
	for _, trade := range trades {
		if trade.AskOrder.Status == engine.OrderStatusFilled {
			ex.removeUserOrderReference(trade.AskOrder.ID, trade.AskOrder.UserID)
		}
		if trade.BidOrder.Status == engine.OrderStatusFilled {
			ex.removeUserOrderReference(trade.BidOrder.ID, trade.BidOrder.UserID)
		}
	}
}

func (ex *Exchange) removeUserOrderReference(orderID engine.OrderID, userID int64) {
	ex.orderIndex.Remove(orderID, userID)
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
