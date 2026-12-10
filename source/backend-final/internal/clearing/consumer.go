package clearing

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/fixedpoint"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/marketmodel"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/outbox"
	"github.com/sirupsen/logrus"
)

type marketAssets struct {
	base       string
	quote      string
	baseScale  uint8
	quoteScale uint8
}

func assetsForMarket(market string) (marketAssets, error) {
	pair, err := marketmodel.ParseName(market)
	if err != nil {
		return marketAssets{}, fmt.Errorf("clearing: unsupported market %q: %w", market, err)
	}
	return marketAssets{base: pair.Base, quote: pair.Quote, baseScale: 8, quoteScale: 6}, nil
}

type Options struct {
	OnBalanceChanged      func(account.BalanceSnapshot)
	AlreadySettled        func(reference string) bool
	OnTradeSettled        func(reference string)
	BatchSize             int
	OrderStatesOnly       bool
	SkipAccountEffects    bool
	WaitTradeProjection   func(context.Context, engine.Event) error
	SettlementWaitTimeout time.Duration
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
	if config.BatchSize <= 0 {
		config.BatchSize = 256
	}
	if config.SettlementWaitTimeout <= 0 {
		config.SettlementWaitTimeout = 30 * time.Second
	}
	return &Consumer{accounts: accounts, options: config}, nil
}

func (c *Consumer) Run(ctx context.Context, outbox *outbox.Outbox) error {
	if outbox == nil {
		return fmt.Errorf("clearing: outbox must not be nil")
	}
	return outbox.RunBatch(ctx, c.options.BatchSize, c.HandleBatch)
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
		if err := c.handleTradeBatch(ctx, []outbox.Record{record}); err != nil {
			return fmt.Errorf("clearing: settle outbox index %d: %w", record.Index, err)
		}
		c.publishTradeBalances(ctx, event)
		return nil
	default:
		return nil
	}
}

func (c *Consumer) HandleBatch(ctx context.Context, records []outbox.Record) error {
	if c.options.SkipAccountEffects {
		return nil
	}
	pendingTrades := make([]outbox.Record, 0, len(records))
	pendingReleases := make([]outbox.Record, 0, len(records))
	flushTrades := func() error {
		if len(pendingTrades) == 0 {
			return nil
		}
		if err := c.handleTradeBatch(ctx, pendingTrades); err != nil {
			return err
		}
		for _, record := range pendingTrades {
			c.publishTradeBalances(ctx, record.Event)
		}
		pendingTrades = pendingTrades[:0]
		return nil
	}
	flushReleases := func() error {
		if len(pendingReleases) == 0 {
			return nil
		}
		if err := c.releaseTerminalOrderBatch(ctx, pendingReleases); err != nil {
			return err
		}
		for _, record := range pendingReleases {
			c.publishOrderBalance(ctx, record.Event)
		}
		pendingReleases = pendingReleases[:0]
		return nil
	}

	for _, record := range records {
		batchRelease := record.Event.Kind == engine.EventKindOrderState &&
			releasesTerminalReservation(record.Event.Order.Order.Status)
		if !batchRelease {
			if err := flushReleases(); err != nil {
				return err
			}
		}
		if c.options.OrderStatesOnly && record.Event.Kind != engine.EventKindOrderState {
			if record.Event.Kind == engine.EventKindTrade {
				if c.options.WaitTradeProjection != nil {
					if err := c.options.WaitTradeProjection(ctx, record.Event); err != nil {
						return err
					}
				}
				if err := c.waitSettled(ctx, record.Event); err != nil {
					return err
				}
				c.publishTradeBalances(ctx, record.Event)
			}
			continue
		}
		if record.Event.Kind == engine.EventKindTrade {
			pendingTrades = append(pendingTrades, record)
			continue
		}
		if record.Event.Kind == engine.EventKindOrderState &&
			terminalOrderStatus(record.Event.Order.Order.Status) {
			if err := flushTrades(); err != nil {
				return err
			}
		}
		if batchRelease {
			pendingReleases = append(pendingReleases, record)
			continue
		}
		if err := c.Handle(ctx, record); err != nil {
			return err
		}
	}
	if err := flushTrades(); err != nil {
		return err
	}
	return flushReleases()
}

func (c *Consumer) waitSettled(ctx context.Context, event engine.Event) error {
	if c.options.AlreadySettled == nil {
		return nil
	}
	waitCtx, cancel := context.WithTimeout(ctx, c.options.SettlementWaitTimeout)
	defer cancel()
	reference := tradeSettlementReference(event)
	if c.options.AlreadySettled(reference) {
		return nil
	}
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		if c.options.AlreadySettled(reference) {
			return nil
		}
		select {
		case <-waitCtx.Done():
			return waitCtx.Err()
		case <-ticker.C:
		}
	}
}

func (c *Consumer) handleTradeBatch(ctx context.Context, records []outbox.Record) error {
	type pendingTrade struct {
		settlement account.TradeSettlement
	}
	pending := make([]pendingTrade, 0, len(records))
	for _, record := range records {
		settlement, err := buildTradeSettlement(record.Event)
		if err != nil {
			return err
		}
		if c.options.AlreadySettled != nil &&
			c.options.AlreadySettled(settlement.Reference) {
			continue
		}
		pending = append(pending, pendingTrade{
			settlement: settlement,
		})
	}
	if len(pending) == 0 {
		return nil
	}

	settlements := make([]account.TradeSettlement, len(pending))
	for i := range pending {
		settlements[i] = pending[i].settlement
	}
	if err := c.accounts.SettleTrades(ctx, settlements); err != nil {
		return fmt.Errorf("clearing: settle outbox batch: %w", err)
	}
	for _, trade := range pending {
		if c.options.OnTradeSettled != nil {
			c.options.OnTradeSettled(trade.settlement.Reference)
		}
	}
	return nil
}

func buildTradeSettlement(event engine.Event) (account.TradeSettlement, error) {
	return buildTradeSettlementForTrade(
		event.Market,
		event.QtyScale,
		event.QuoteScale,
		event.Trade,
	)
}

func BuildTradeSettlements(
	market string,
	qtyScale uint8,
	quoteScale uint8,
	trades []engine.TradeEvent,
) ([]account.TradeSettlement, error) {
	settlements := make([]account.TradeSettlement, 0, len(trades))
	for _, trade := range trades {
		settlement, err := buildTradeSettlementForTrade(market, qtyScale, quoteScale, trade)
		if err != nil {
			return nil, err
		}
		settlements = append(settlements, settlement)
	}
	return settlements, nil
}

func buildTradeSettlementForTrade(
	market string,
	qtyScale uint8,
	quoteScale uint8,
	trade engine.TradeEvent,
) (account.TradeSettlement, error) {
	assets, err := assetsForMarket(market)
	if err != nil {
		return account.TradeSettlement{}, err
	}
	baseAmount, err := scaledAmount(int64(trade.Size), qtyScale, assets.baseScale)
	if err != nil {
		return account.TradeSettlement{}, err
	}
	quoteAmount, err := scaledAmount(int64(trade.QuoteUnits), quoteScale, assets.quoteScale)
	if err != nil {
		return account.TradeSettlement{}, err
	}
	return account.TradeSettlement{
		Reference:               tradeSettlementReferenceForTrade(market, trade),
		BuyerUserID:             trade.BidOrder.UserID,
		SellerUserID:            trade.AskOrder.UserID,
		BuyerQuoteReservationID: OrderReservationID(trade.BidOrder.ID),
		SellerBaseReservationID: OrderReservationID(trade.AskOrder.ID),
		BaseCurrency:            assets.base,
		QuoteCurrency:           assets.quote,
		BaseAmount:              baseAmount,
		QuoteAmount:             quoteAmount,
	}, nil
}

func (c *Consumer) handleOrderState(ctx context.Context, event engine.Event) error {
	order := event.Order.Order
	if !releasesTerminalReservation(order.Status) {
		return nil
	}
	if _, err := c.accounts.ReleaseReservation(ctx, OrderReservationID(order.ID)); err != nil &&
		!errors.Is(err, account.ErrReservationNotFound) {
		return fmt.Errorf("clearing: release terminal order reservation for order %d: %w", order.ID, err)
	}
	return nil
}

func (c *Consumer) releaseTerminalOrderBatch(
	ctx context.Context,
	records []outbox.Record,
) error {
	reservationIDs := make([]string, len(records))
	for i, record := range records {
		reservationIDs[i] = OrderReservationID(record.Event.Order.Order.ID)
	}
	_, errs := c.accounts.ReleaseReservations(ctx, reservationIDs)
	for i, err := range errs {
		if err == nil || errors.Is(err, account.ErrReservationNotFound) {
			continue
		}
		return fmt.Errorf(
			"clearing: release terminal order reservation for batch index %d: %w",
			records[i].Index,
			err,
		)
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

func releasesTerminalReservation(status engine.OrderStatus) bool {
	switch status {
	case engine.OrderStatusCanceled,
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
	return tradeSettlementReferenceForTrade(event.Market, event.Trade)
}

func tradeSettlementReferenceForTrade(market string, trade engine.TradeEvent) string {
	return fmt.Sprintf(
		"trade:%s:%d:%s:%s",
		market,
		trade.Timestamp,
		trade.AskOrder.ID,
		trade.BidOrder.ID,
	)
}

func scaledAmount(value int64, fromScale uint8, toScale uint8) (account.Amount, error) {
	scaled, err := fixedpoint.Rescale(value, fromScale, toScale)
	if err != nil || scaled <= 0 {
		return 0, account.ErrInvalidAmount
	}
	return account.Amount(scaled), nil
}
