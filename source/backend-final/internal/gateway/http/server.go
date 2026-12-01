package httpapi

import (
	"context"
	"crypto/ecdsa"
	"encoding/json"
	"fmt"
	"log"
	"math/big"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/anthdm/crypto-exchange/internal/account"
	"github.com/anthdm/crypto-exchange/internal/engine"
	userservice "github.com/anthdm/crypto-exchange/internal/user"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
	"github.com/sirupsen/logrus"
)

const (
	MarketETH Market = "ETH"

	MarketOrder OrderType = "MARKET"
	LimitOrder  OrderType = "LIMIT"

	exchangePrivateKey = "4f3edf983ac636a65a842ce7c78d9aa706d3b113bce9c46f30d7d21715b23b1d"
)

type (
	OrderType string
	Market    string

	PlaceOrderRequest struct {
		UserID int64
		Type   OrderType // limit or market
		Bid    bool
		Size   float64
		Price  float64
		Market Market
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

	MatchedOrder struct {
		UserID int64
		Price  float64
		Size   float64
		ID     engine.OrderID
	}

	APIError struct {
		Error string
	}
)

func StartServer(users *userservice.Service, accounts *account.Service) {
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
		AllowHeaders: []string{echo.HeaderContentType},
	}))

	client, err := ethclient.Dial("http://localhost:8545")
	if err != nil {
		log.Fatal(err)
	}

	ex, err := NewExchange(exchangePrivateKey, client, users, accounts)
	if err != nil {
		log.Fatal(err)
	}

	ex.registerUser("829e924fdf021ba3dbbc4225edfece9aca04b929d6e75613329ca6f1d31c0bb4", 8)
	ex.registerUser("a453611d9419d0e56f499079478fd72c37b251a94bfde4d19872c44cf65386e3", 7)
	ex.registerUser("e485d098507f54e7733a205420dfddbe58db035fa577fc294ebd14db90767a52", 666)
	ex.seedDemoAccounts(context.Background())

	e.POST("/order", ex.handlePlaceOrder)
	e.POST("/users", ex.handleCreateUser)
	e.GET("/users/:userID", ex.handleGetUser)
	e.GET("/users/:userID/accounts", ex.handleGetUserAccounts)
	e.POST("/users/:userID/accounts/:currency/deposit", ex.handleDeposit)

	e.GET("/trades/:market", ex.handleGetTrades)
	e.GET("/order/:userID", ex.handleGetOrders)
	e.GET("/book/:market", ex.handleGetBook)
	e.GET("/book/:market/bid", ex.handleGetBestBid)
	e.GET("/book/:market/ask", ex.handleGetBestAsk)

	e.DELETE("/order/:id", ex.cancelOrder)

	e.Start(serverAddress())
}

func serverAddress() string {
	if addr := os.Getenv("EXCHANGE_ADDR"); addr != "" {
		return addr
	}
	return ":3002"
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
	Orders     map[int64][]engine.OrderID
	PrivateKey *ecdsa.PrivateKey
	orderbooks map[Market]*engine.Orderbook
	orderIDs   *engine.OrderIDSequencer
	users      *userservice.Service
	accounts   *account.Service
}

func NewExchange(privateKey string, client *ethclient.Client, users *userservice.Service, accounts *account.Service) (*Exchange, error) {
	orderbooks := make(map[Market]*engine.Orderbook)
	orderbooks[MarketETH] = engine.NewOrderbook()

	nodeID, err := sequencerNodeID()
	if err != nil {
		return nil, err
	}
	orderIDs, err := engine.NewOrderIDSequencer(nodeID)
	if err != nil {
		return nil, err
	}

	pk, err := crypto.HexToECDSA(privateKey)
	if err != nil {
		return nil, err
	}

	return &Exchange{
		Client:     client,
		Users:      make(map[int64]*User),
		Orders:     make(map[int64][]engine.OrderID),
		PrivateKey: pk,
		orderbooks: orderbooks,
		orderIDs:   orderIDs,
		users:      users,
		accounts:   accounts,
	}, nil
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

	ex.mu.RLock()
	orderIDs := append([]engine.OrderID(nil), ex.Orders[int64(userID)]...)
	ex.mu.RUnlock()

	ob, ok := ex.orderbooks[MarketETH]
	if !ok {
		return c.JSON(http.StatusInternalServerError, APIError{Error: "orderbook not found"})
	}
	ordersResp := &GetOrdersResponse{
		Asks: []Order{},
		Bids: []Order{},
	}

	for _, orderID := range orderIDs {
		orderSnapshot, ok := ob.OpenOrder(orderID)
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
	userID, err := parsePositiveID(c.QueryParam("userID"))
	if err != nil {
		return c.JSON(http.StatusBadRequest, APIError{Error: "userID is required"})
	}

	ob, ok := ex.orderbooks[MarketETH]
	if !ok {
		return c.JSON(http.StatusBadRequest, APIError{Error: "orderbook not found"})
	}
	order, ok := ob.OpenOrder(id)
	if !ok {
		return c.JSON(http.StatusNotFound, APIError{Error: "order not found"})
	}
	if order.UserID != userID {
		return c.JSON(http.StatusForbidden, APIError{Error: "order does not belong to user"})
	}
	if err := ob.CancelOrderByID(id); err != nil {
		return c.JSON(http.StatusNotFound, APIError{Error: err.Error()})
	}

	released, err := ex.releaseOrderReservation(c.Request().Context(), orderReservationID(id))
	if err != nil {
		logrus.WithError(err).WithField("orderID", id).Error("order canceled but reservation release failed")
		return c.JSON(http.StatusInternalServerError, APIError{Error: "order canceled but reservation release failed"})
	}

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

func (ex *Exchange) handlePlaceMarketOrder(market Market, order *engine.Order) ([]engine.TradeEvent, []*MatchedOrder, error) {
	ob, ok := ex.orderbooks[market]
	if !ok {
		return nil, nil, fmt.Errorf("orderbook not found")
	}

	matches, err := ob.PlaceMarketOrder(order)
	if err != nil {
		return nil, nil, err
	}

	matchedOrders := make([]*MatchedOrder, len(matches))

	isBid := false
	if order.Bid {
		isBid = true
	}

	totalSizeFilled := 0.0
	sumPrice := 0.0
	for i := 0; i < len(matchedOrders); i++ {
		id := matches[i].BidOrder.ID
		limitUserID := matches[i].BidOrder.UserID
		if isBid {
			limitUserID = matches[i].AskOrder.UserID
			id = matches[i].AskOrder.ID
		}

		matchedOrders[i] = &MatchedOrder{
			UserID: limitUserID,
			ID:     id,
			Size:   matches[i].Size,
			Price:  matches[i].Price,
		}

		totalSizeFilled += matches[i].Size
		sumPrice += matches[i].Price
	}

	avgPrice := sumPrice / float64(len(matches))

	logrus.WithFields(logrus.Fields{
		"type":     order.Type(),
		"size":     totalSizeFilled,
		"avgPrice": avgPrice,
	}).Info("filled market order")

	return matches, matchedOrders, nil
}

func (ex *Exchange) handlePlaceLimitOrder(market Market, price float64, order *engine.Order) ([]engine.TradeEvent, error) {
	ob, ok := ex.orderbooks[market]
	if !ok {
		return nil, fmt.Errorf("orderbook not found")
	}
	if order.Size <= 0 {
		return nil, fmt.Errorf("limit order size must be positive")
	}
	if price <= 0 {
		return nil, fmt.Errorf("limit order price must be positive")
	}

	matches, err := ob.PlaceLimitOrder(price, order)
	if err != nil {
		return nil, err
	}

	// keep track of the user orders
	ex.mu.Lock()
	ex.Orders[order.UserID] = append(ex.Orders[order.UserID], order.ID)
	ex.mu.Unlock()

	return matches, nil
}

type PlaceOrderResponse struct {
	OrderID engine.OrderID
}

func (ex *Exchange) handlePlaceOrder(c echo.Context) error {
	var placeOrderData PlaceOrderRequest
	if err := json.NewDecoder(c.Request().Body).Decode(&placeOrderData); err != nil {
		return err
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

	market := Market(placeOrderData.Market)
	orderbook, ok := ex.orderbooks[market]
	if !ok {
		return c.JSON(http.StatusBadRequest, APIError{Error: "market not found"})
	}
	orderID, err := ex.orderIDs.NextOrderID()
	if err != nil {
		return c.JSON(http.StatusServiceUnavailable, APIError{Error: err.Error()})
	}
	order := engine.NewOrderWithID(
		orderID,
		placeOrderData.UserID,
		placeOrderData.Size,
		placeOrderData.Bid,
		time.Now().UnixNano(),
	)

	reservationID, err := ex.reserveOrderFunds(
		c.Request().Context(),
		market,
		placeOrderData.Type,
		placeOrderData.Price,
		order,
		orderbook,
	)
	if err != nil {
		return c.JSON(accountHTTPStatus(err), APIError{Error: err.Error()})
	}

	// Limit orders
	if placeOrderData.Type == LimitOrder {
		matches, err := ex.handlePlaceLimitOrder(market, placeOrderData.Price, order)
		if err != nil {
			ex.releaseReservationAfterFailure(c.Request().Context(), reservationID)
			return c.JSON(http.StatusBadRequest, APIError{Error: err.Error()})
		}
		if err := ex.handleMatches(c.Request().Context(), market, matches); err != nil {
			return c.JSON(http.StatusInternalServerError, APIError{Error: err.Error()})
		}
	}

	// market orders
	if placeOrderData.Type == MarketOrder {
		matches, _, err := ex.handlePlaceMarketOrder(market, order)
		if err != nil {
			ex.releaseReservationAfterFailure(c.Request().Context(), reservationID)
			return c.JSON(http.StatusBadRequest, APIError{Error: err.Error()})
		}
		if err := ex.handleMatches(c.Request().Context(), market, matches); err != nil {
			return c.JSON(http.StatusInternalServerError, APIError{Error: err.Error()})
		}
	}

	resp := &PlaceOrderResponse{
		OrderID: order.ID,
	}

	return c.JSON(200, resp)
}

func (ex *Exchange) handleMatches(ctx context.Context, market Market, trades []engine.TradeEvent) error {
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
