package clearing

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/big"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/outbox"
	"github.com/sirupsen/logrus"
)

type marketAssets struct {
	base       string
	quote      string
	baseScale  int64
	quoteScale int64
}

func assetsForMarket(market string) (marketAssets, error) {
	switch market {
	case "ETH":
		return marketAssets{base: "ETH", quote: "USDT", baseScale: 100_000_000, quoteScale: 1_000_000}, nil
	case "BTC":
		return marketAssets{base: "BTC", quote: "USDT", baseScale: 100_000_000, quoteScale: 1_000_000}, nil
	default:
		return marketAssets{}, fmt.Errorf("clearing: unsupported market %q", market)
	}
}

type Options struct {
	OnBalanceChanged func(account.BalanceSnapshot)
}

type Consumer struct {
	accounts *account.Service
	options  Options
}

func NewConsumer(accounts *account.Service, options ...Options) (*Consumer, error) {
	if accounts == nil {
		return nil, fmt.Errorf("clearing: account service must not be nil")
	}
	var config Options
	if len(options) > 0 {
		config = options[0]
	}
	return &Consumer{accounts: accounts, options: config}, nil
}

func (c *Consumer) Run(ctx context.Context, outbox *outbox.Outbox) error {
	if outbox == nil {
		return fmt.Errorf("clearing: outbox must not be nil")
	}
	return outbox.Run(ctx, c.Handle)
}

func (c *Consumer) Handle(ctx context.Context, record outbox.Record) error {
	event := record.Event
	switch event.Kind {
	case engine.EventKindOrderState:
		if err := c.handleOrderState(ctx, event); err != nil {
			return err
		}
		c.publishOrderBalance(ctx, event)
		return nil
	case engine.EventKindTrade:
		if err := c.handleTrade(ctx, event); err != nil {
			return fmt.Errorf("clearing: settle outbox index %d: %w", record.Index, err)
		}
		c.publishTradeBalances(ctx, event)
		return nil
	default:
		return nil
	}
}

func (c *Consumer) handleTrade(ctx context.Context, event engine.Event) error {
	assets, err := assetsForMarket(event.Market)
	if err != nil {
		return err
	}
	baseAmount, err := scaledValue(event.Trade.Size, assets.baseScale)
	if err != nil {
		return err
	}
	quoteAmount, err := scaledProduct(event.Trade.Price, event.Trade.Size, assets.quoteScale)
	if err != nil {
		return err
	}
	settlement := account.TradeSettlement{
		Reference:               tradeSettlementReference(event),
		BuyerUserID:             event.Trade.BidOrder.UserID,
		SellerUserID:            event.Trade.AskOrder.UserID,
		BuyerQuoteReservationID: OrderReservationID(event.Trade.BidOrder.ID),
		SellerBaseReservationID: OrderReservationID(event.Trade.AskOrder.ID),
		BaseCurrency:            assets.base,
		QuoteCurrency:           assets.quote,
		BaseAmount:              baseAmount,
		QuoteAmount:             quoteAmount,
	}
	if err := c.accounts.SettleTrade(ctx, settlement); err != nil {
		return err
	}

	for _, order := range []engine.OrderSnapshot{event.Trade.AskOrder, event.Trade.BidOrder} {
		if order.Status != engine.OrderStatusFilled {
			continue
		}
		if _, err := c.accounts.ReleaseReservation(ctx, OrderReservationID(order.ID)); err != nil &&
			!errors.Is(err, account.ErrReservationNotFound) {
			return fmt.Errorf("clearing: release filled reservation for order %d: %w", order.ID, err)
		}
	}
	return nil
}

func (c *Consumer) handleOrderState(ctx context.Context, event engine.Event) error {
	order := event.Order.Order
	if terminalOrderStatus(order.Status) {
		if _, err := c.accounts.ReleaseReservation(ctx, OrderReservationID(order.ID)); err != nil &&
			!errors.Is(err, account.ErrReservationNotFound) {
			return fmt.Errorf("clearing: release terminal order reservation for order %d: %w", order.ID, err)
		}
	}
	return nil
}

func (c *Consumer) publishOrderBalance(ctx context.Context, event engine.Event) {
	if c.options.OnBalanceChanged == nil || event.Order.Order.UserID <= 0 {
		return
	}
	assets, err := assetsForMarket(event.Market)
	if err != nil {
		logrus.WithError(err).WithField("market", event.Market).Warn("publish private order balance")
		return
	}
	currency := assets.base
	if event.Order.Order.Bid {
		currency = assets.quote
	}
	c.publishBalance(ctx, event.Order.Order.UserID, currency)
}

func (c *Consumer) publishTradeBalances(ctx context.Context, event engine.Event) {
	if c.options.OnBalanceChanged == nil {
		return
	}
	assets, err := assetsForMarket(event.Market)
	if err != nil {
		logrus.WithError(err).WithField("market", event.Market).Warn("publish private trade balances")
		return
	}
	keys := []assetKey{
		{userID: event.Trade.BidOrder.UserID, currency: assets.base},
		{userID: event.Trade.BidOrder.UserID, currency: assets.quote},
		{userID: event.Trade.AskOrder.UserID, currency: assets.base},
		{userID: event.Trade.AskOrder.UserID, currency: assets.quote},
	}
	seen := make(map[assetKey]struct{}, len(keys))
	for _, key := range keys {
		if key.userID <= 0 {
			continue
		}
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		c.publishBalance(ctx, key.userID, key.currency)
	}
}

type assetKey struct {
	userID   int64
	currency string
}

func (c *Consumer) publishBalance(ctx context.Context, userID int64, currency string) {
	balance, err := c.accounts.Balance(ctx, userID, currency)
	if err != nil {
		logrus.WithError(err).WithFields(logrus.Fields{
			"userID":   userID,
			"currency": currency,
		}).Warn("load balance for private stream")
		return
	}
	c.options.OnBalanceChanged(balance)
}

func terminalOrderStatus(status engine.OrderStatus) bool {
	switch status {
	case engine.OrderStatusFilled,
		engine.OrderStatusCanceled,
		engine.OrderStatusExpired,
		engine.OrderStatusRejected:
		return true
	default:
		return false
	}
}

func OrderReservationID(id engine.OrderID) string {
	return "order:" + id.String()
}

func tradeSettlementReference(event engine.Event) string {
	return fmt.Sprintf(
		"trade:%s:%d:%s:%s",
		event.Market,
		event.Trade.Timestamp,
		event.Trade.AskOrder.ID,
		event.Trade.BidOrder.ID,
	)
}

func scaledProduct(a, b float64, scale int64) (account.Amount, error) {
	left, err := positiveFloatRat(a)
	if err != nil {
		return 0, err
	}
	right, err := positiveFloatRat(b)
	if err != nil {
		return 0, err
	}
	return scaledRat(new(big.Rat).Mul(left, right), scale)
}

func scaledValue(value float64, scale int64) (account.Amount, error) {
	rat, err := positiveFloatRat(value)
	if err != nil {
		return 0, err
	}
	return scaledRat(rat, scale)
}

func positiveFloatRat(value float64) (*big.Rat, error) {
	if value <= 0 || math.IsNaN(value) || math.IsInf(value, 0) {
		return nil, fmt.Errorf("amount must be finite and positive")
	}
	rat := new(big.Rat).SetFloat64(value)
	if rat == nil {
		return nil, fmt.Errorf("invalid amount")
	}
	return rat, nil
}

func scaledRat(value *big.Rat, scale int64) (account.Amount, error) {
	scaled := new(big.Rat).Mul(value, new(big.Rat).SetInt64(scale))
	numerator := scaled.Num()
	denominator := scaled.Denom()
	quotient := new(big.Int)
	remainder := new(big.Int)
	quotient.QuoRem(numerator, denominator, remainder)
	if remainder.Sign() > 0 {
		quotient.Add(quotient, big.NewInt(1))
	}
	if !quotient.IsInt64() || quotient.Sign() <= 0 {
		return 0, account.ErrInvalidAmount
	}
	return account.Amount(quotient.Int64()), nil
}
