package simulator

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"os"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	httpapi "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/gateway/http"
)

var Endpoint = exchangeEndpoint()

func exchangeEndpoint() string {
	if endpoint := os.Getenv("EXCHANGE_URL"); endpoint != "" {
		return endpoint
	}
	return "http://localhost:3002"
}

type PlaceOrderParams struct {
	UserID          int64
	Bid             bool
	ProtectionPrice float64
	QuantityUnit    string
	TimeInForce     string
	// Price only needed for placing LIMIT orders.
	Price float64
	Size  float64
}

type Client struct {
	*http.Client
}

func NewClient() *Client {
	return &Client{
		Client: http.DefaultClient,
	}
}

func (c *Client) GetTrades(market string) ([]*engine.TradeEvent, error) {
	e := fmt.Sprintf("%s/trades/%s", Endpoint, market)
	req, err := http.NewRequest(http.MethodGet, e, nil)
	if err != nil {
		return nil, err
	}

	resp, err := c.Do(req)
	if err != nil {
		return nil, err
	}

	trades := []*engine.TradeEvent{}
	if err := json.NewDecoder(resp.Body).Decode(&trades); err != nil {
		return nil, err
	}

	return trades, nil
}

func (c *Client) GetOrders(userID int64) (*httpapi.GetOrdersResponse, error) {
	e := fmt.Sprintf("%s/order/%d", Endpoint, userID)
	req, err := http.NewRequest(http.MethodGet, e, nil)
	if err != nil {
		return nil, err
	}

	resp, err := c.Do(req)
	if err != nil {
		return nil, err
	}

	orders := httpapi.GetOrdersResponse{}
	if err := json.NewDecoder(resp.Body).Decode(&orders); err != nil {
		return nil, err
	}

	return &orders, nil
}

func (c *Client) PlaceMarketOrder(p *PlaceOrderParams) (*httpapi.PlaceOrderResponse, error) {
	params := &httpapi.PlaceOrderRequest{
		UserID:          p.UserID,
		Type:            httpapi.MarketOrder,
		Bid:             p.Bid,
		Size:            p.Size,
		Market:          httpapi.MarketETH,
		ProtectionPrice: p.ProtectionPrice,
		QuantityUnit:    p.QuantityUnit,
		TimeInForce:     p.TimeInForce,
	}

	body, err := json.Marshal(params)
	if err != nil {
		return nil, err
	}

	e := Endpoint + "/order"
	req, err := http.NewRequest(http.MethodPost, e, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}

	resp, err := c.Do(req)
	if err != nil {
		return nil, err
	}

	placeOrderResponse := &httpapi.PlaceOrderResponse{}
	if err := json.NewDecoder(resp.Body).Decode(placeOrderResponse); err != nil {
		return nil, err
	}

	return placeOrderResponse, nil
}

func (c *Client) GetBestAsk() (*httpapi.Order, error) {
	e := fmt.Sprintf("%s/book/ETH/ask", Endpoint)
	req, err := http.NewRequest(http.MethodGet, e, nil)
	if err != nil {
		return nil, err
	}

	resp, err := c.Do(req)
	if err != nil {
		return nil, err
	}

	order := &httpapi.Order{}
	if err := json.NewDecoder(resp.Body).Decode(order); err != nil {
		return nil, err
	}

	return order, err
}

func (c *Client) GetBestBid() (*httpapi.Order, error) {
	e := fmt.Sprintf("%s/book/ETH/bid", Endpoint)
	req, err := http.NewRequest(http.MethodGet, e, nil)
	if err != nil {
		return nil, err
	}

	resp, err := c.Do(req)
	if err != nil {
		return nil, err
	}

	order := &httpapi.Order{}
	if err := json.NewDecoder(resp.Body).Decode(order); err != nil {
		return nil, err
	}

	return order, err
}

func (c *Client) CancelOrder(orderID engine.OrderID, userID int64) error {
	e := fmt.Sprintf("%s/order/%s?userID=%d", Endpoint, orderID.String(), userID)
	req, err := http.NewRequest(http.MethodDelete, e, nil)
	if err != nil {
		return err
	}

	_, err = c.Do(req)
	if err != nil {
		return err
	}

	return nil
}

func (c *Client) PlaceLimitOrder(p *PlaceOrderParams) (*httpapi.PlaceOrderResponse, error) {
	if p.Size == 0.0 {
		return nil, fmt.Errorf("size cannot be 0 when placing a limit order")
	}

	params := &httpapi.PlaceOrderRequest{
		UserID:       p.UserID,
		Type:         httpapi.LimitOrder,
		Bid:          p.Bid,
		Size:         p.Size,
		Price:        p.Price,
		Market:       httpapi.MarketETH,
		QuantityUnit: p.QuantityUnit,
		TimeInForce:  p.TimeInForce,
	}

	body, err := json.Marshal(params)
	if err != nil {
		return nil, err
	}

	e := Endpoint + "/order"
	req, err := http.NewRequest(http.MethodPost, e, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}

	resp, err := c.Do(req)
	if err != nil {
		return nil, err
	}

	placeOrderResponse := &httpapi.PlaceOrderResponse{}
	if err := json.NewDecoder(resp.Body).Decode(placeOrderResponse); err != nil {
		return nil, err
	}

	return placeOrderResponse, nil
}
