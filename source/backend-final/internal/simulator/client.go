package simulator

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/fixedpoint"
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
	ProtectionPrice engine.PriceTicks
	QuantityUnit    string
	TimeInForce     string
	// Price only needed for placing LIMIT orders.
	Price engine.PriceTicks
	Size  engine.QtyLots
}

type Client struct {
	*http.Client
	apiKey      string
	accessToken string
}

func NewClient() *Client {
	return &Client{
		Client:      http.DefaultClient,
		apiKey:      strings.TrimSpace(os.Getenv("EXCHANGE_API_KEY")),
		accessToken: strings.TrimSpace(os.Getenv("EXCHANGE_ACCESS_TOKEN")),
	}
}

func NewClientWithCredentials(httpClient *http.Client, apiKey, accessToken string) *Client {
	if httpClient == nil {
		httpClient = http.DefaultClient
	}
	return &Client{
		Client:      httpClient,
		apiKey:      strings.TrimSpace(apiKey),
		accessToken: strings.TrimSpace(accessToken),
	}
}

func (c *Client) Authenticated() bool {
	return c.apiKey != "" || c.accessToken != ""
}

func (c *Client) GetTrades(market string) ([]*engine.TradeEvent, error) {
	e := fmt.Sprintf("%s/trades/%s", Endpoint, market)
	trades := []*engine.TradeEvent{}
	if err := c.doJSON(http.MethodGet, e, nil, false, &trades); err != nil {
		return nil, err
	}
	return trades, nil
}

func (c *Client) GetOrders(userID int64) (*httpapi.GetOrdersResponse, error) {
	e := fmt.Sprintf("%s/order/%d", Endpoint, userID)
	orders := httpapi.GetOrdersResponse{}
	if err := c.doJSON(http.MethodGet, e, nil, true, &orders); err != nil {
		return nil, err
	}
	return &orders, nil
}

func (c *Client) PlaceMarketOrder(p *PlaceOrderParams) (*httpapi.PlaceOrderResponse, error) {
	rules := engine.DefaultMarketRules()
	params := &httpapi.PlaceOrderRequest{
		Type:            httpapi.MarketOrder,
		Bid:             p.Bid,
		Size:            fixedpoint.FormatInt64(int64(p.Size), rules.QtyScale),
		Market:          httpapi.MarketETH,
		ProtectionPrice: formatOptionalPrice(p.ProtectionPrice, rules.PriceScale),
		QuantityUnit:    p.QuantityUnit,
		TimeInForce:     p.TimeInForce,
	}

	e := Endpoint + "/order"
	placeOrderResponse := &httpapi.PlaceOrderResponse{}
	if err := c.doJSON(http.MethodPost, e, params, true, placeOrderResponse); err != nil {
		return nil, err
	}
	return placeOrderResponse, nil
}

func (c *Client) GetBestAsk() (*httpapi.Order, error) {
	e := fmt.Sprintf("%s/book/ETH/ask", Endpoint)
	order := &httpapi.Order{}
	if err := c.doJSON(http.MethodGet, e, nil, false, order); err != nil {
		return nil, err
	}
	return order, nil
}

func (c *Client) GetBestBid() (*httpapi.Order, error) {
	e := fmt.Sprintf("%s/book/ETH/bid", Endpoint)
	order := &httpapi.Order{}
	if err := c.doJSON(http.MethodGet, e, nil, false, order); err != nil {
		return nil, err
	}
	return order, nil
}

func (c *Client) CancelOrder(orderID engine.OrderID, userID int64) error {
	e := fmt.Sprintf("%s/order/%s?userID=%d", Endpoint, orderID.String(), userID)
	return c.doJSON(http.MethodDelete, e, nil, true, nil)
}

func (c *Client) PlaceLimitOrder(p *PlaceOrderParams) (*httpapi.PlaceOrderResponse, error) {
	if p.Size == 0 {
		return nil, fmt.Errorf("size cannot be 0 when placing a limit order")
	}
	rules := engine.DefaultMarketRules()

	params := &httpapi.PlaceOrderRequest{
		Type:         httpapi.LimitOrder,
		Bid:          p.Bid,
		Size:         fixedpoint.FormatInt64(int64(p.Size), rules.QtyScale),
		Price:        fixedpoint.FormatInt64(int64(p.Price), rules.PriceScale),
		Market:       httpapi.MarketETH,
		QuantityUnit: p.QuantityUnit,
		TimeInForce:  p.TimeInForce,
	}

	e := Endpoint + "/order"
	placeOrderResponse := &httpapi.PlaceOrderResponse{}
	if err := c.doJSON(http.MethodPost, e, params, true, placeOrderResponse); err != nil {
		return nil, err
	}
	return placeOrderResponse, nil
}

func ParseOrderPrice(order httpapi.Order) (engine.PriceTicks, error) {
	if order.PriceTicks == "" && strings.TrimSpace(order.Price) == "" {
		return 0, nil
	}
	if order.PriceTicks != "" {
		value, err := strconv.ParseInt(order.PriceTicks, 10, 64)
		if err != nil {
			return 0, err
		}
		return engine.PriceTicks(value), nil
	}
	value, err := fixedpoint.ParseInt64(order.Price, order.PriceScale)
	return engine.PriceTicks(value), err
}

func formatOptionalPrice(price engine.PriceTicks, scale uint8) string {
	if price <= 0 {
		return ""
	}
	return fixedpoint.FormatInt64(int64(price), scale)
}

func (c *Client) doJSON(
	method string,
	endpoint string,
	payload any,
	authenticated bool,
	target any,
) error {
	var body io.Reader
	if payload != nil {
		encoded, err := json.Marshal(payload)
		if err != nil {
			return err
		}
		body = bytes.NewReader(encoded)
	}

	request, err := http.NewRequest(method, endpoint, body)
	if err != nil {
		return err
	}
	if payload != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	if authenticated {
		switch {
		case c.apiKey != "":
			request.Header.Set("X-API-Key", c.apiKey)
		case c.accessToken != "":
			request.Header.Set("Authorization", "Bearer "+c.accessToken)
		default:
			return errors.New("exchange client has no API credentials")
		}
	}

	response, err := c.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()

	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		body, readErr := io.ReadAll(io.LimitReader(response.Body, 1<<20))
		if readErr != nil {
			return fmt.Errorf("exchange api returned status %d", response.StatusCode)
		}
		apiError := httpapi.APIError{}
		if json.Unmarshal(body, &apiError) == nil && apiError.Error != "" {
			return fmt.Errorf("exchange api: %s", apiError.Error)
		}
		return fmt.Errorf("exchange api returned status %d", response.StatusCode)
	}
	if target == nil {
		return nil
	}
	if err := json.NewDecoder(response.Body).Decode(target); err != nil {
		return fmt.Errorf("decode exchange response: %w", err)
	}
	return nil
}
