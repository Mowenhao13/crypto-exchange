package httpapi

import (
	"context"
	"fmt"
	"math/big"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/fixedpoint"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/marketmodel"
	"github.com/sirupsen/logrus"
)

const (
	assetETH  = "ETH"
	assetBTC  = "BTC"
	assetUSDT = "USDT"
)

type marketAssets struct {
	Base       string
	Quote      string
	BaseScale  uint8
	QuoteScale uint8
	Rules      engine.MarketRules
}

func assetsForMarket(market Market) (marketAssets, error) {
	pair, err := marketmodel.ParseName(string(market))
	if err != nil {
		return marketAssets{}, fmt.Errorf("market not found: %w", err)
	}
	return marketAssets{
		Base:       pair.Base,
		Quote:      pair.Quote,
		BaseScale:  8,
		QuoteScale: 6,
		Rules:      defaultMarketRules(),
	}, nil
}

func orderReservationID(id engine.OrderID) string {
	return "order:" + id.String()
}

func orderResponse(snapshot engine.OrderSnapshot, rules engine.MarketRules) Order {
	return Order{
		UserID:       snapshot.UserID,
		ID:           snapshot.ID,
		Price:        fixedpoint.FormatInt64(int64(snapshot.Price), rules.PriceScale),
		PriceTicks:   strconv.FormatInt(int64(snapshot.Price), 10),
		Size:         fixedpoint.FormatInt64(int64(snapshot.Size), rules.QtyScale),
		QtyLots:      strconv.FormatInt(int64(snapshot.Size), 10),
		PriceScale:   rules.PriceScale,
		QtyScale:     rules.QtyScale,
		QuoteScale:   rules.QuoteScale,
		ScaleVersion: rules.ScaleVersion,
		Bid:          snapshot.Bid,
		Timestamp:    snapshot.Timestamp,
	}
}

func publicTradeResponse(market Market, trade engine.TradeEvent, rules engine.MarketRules) PublicTrade {
	return PublicTrade{
		TradeID:      trade.TradeID,
		Market:       market,
		Price:        fixedpoint.FormatInt64(int64(trade.Price), rules.PriceScale),
		PriceTicks:   strconv.FormatInt(int64(trade.Price), 10),
		Qty:          fixedpoint.FormatInt64(int64(trade.Size), rules.QtyScale),
		QtyLots:      strconv.FormatInt(int64(trade.Size), 10),
		QuoteQty:     fixedpoint.FormatInt64(int64(trade.QuoteUnits), rules.QuoteScale),
		QuoteUnits:   strconv.FormatInt(int64(trade.QuoteUnits), 10),
		PriceScale:   rules.PriceScale,
		QtyScale:     rules.QtyScale,
		QuoteScale:   rules.QuoteScale,
		ScaleVersion: rules.ScaleVersion,
		AggressorBid: trade.AggressorBid,
		Timestamp:    trade.Timestamp,
	}
}

func engineOrderType(orderType OrderType) engine.OrderType {
	if orderType == MarketOrder {
		return engine.OrderTypeMarket
	}
	return engine.OrderTypeLimit
}

func engineOrderQuantityUnit(raw string) (engine.QuantityUnit, error) {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "", "BASE":
		return engine.QuantityUnitBase, nil
	case "QUOTE":
		return engine.QuantityUnitQuote, nil
	default:
		return 0, fmt.Errorf("quantityUnit must be BASE or QUOTE")
	}
}

func engineOrderTimeInForce(orderType OrderType, raw string) (engine.TimeInForce, error) {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "":
		if orderType == MarketOrder {
			return engine.TimeInForceIOC, nil
		}
		return engine.TimeInForceGTC, nil
	case "GTC":
		if orderType == MarketOrder {
			return 0, fmt.Errorf("market orders require IOC")
		}
		return engine.TimeInForceGTC, nil
	case "IOC":
		return engine.TimeInForceIOC, nil
	case "FOK":
		if orderType == MarketOrder {
			return 0, fmt.Errorf("market orders require IOC")
		}
		return engine.TimeInForceFOK, nil
	default:
		return 0, fmt.Errorf("timeInForce must be GTC, IOC, or FOK")
	}
}

func resolvedMarketProtection(
	orderbook *engine.Orderbook,
	bid bool,
	requested engine.PriceTicks,
) engine.PriceTicks {
	if requested > 0 {
		return requested
	}
	rules := orderbook.MarketRules()
	if bid {
		asks := orderbook.Asks()
		if len(asks) == 0 {
			return 0
		}
		price := applyBPS(asks[0].Price, 10_000+defaultMarketProtectionBPS, true)
		return roundPriceToTick(price, rules.PriceTick, true)
	}
	bids := orderbook.Bids()
	if len(bids) == 0 {
		return 0
	}
	price := applyBPS(bids[0].Price, 10_000-defaultMarketProtectionBPS, false)
	return roundPriceToTick(price, rules.PriceTick, false)
}

func tradeSettlementReference(market Market, trade engine.TradeEvent) string {
	return fmt.Sprintf(
		"trade:%s:%d:%s:%s",
		market,
		trade.Timestamp,
		trade.AskOrder.ID,
		trade.BidOrder.ID,
	)
}

type orderReservationPlan struct {
	reservationID string
	userID        int64
	baseCurrency  string
	quoteCurrency string
	currency      string
	amount        account.Amount
}

func prepareOrderReservation(
	market Market,
	orderType OrderType,
	price engine.PriceTicks,
	order engine.OrderSpec,
	orderbook *engine.Orderbook,
) (orderReservationPlan, error) {
	plan := orderReservationPlan{
		reservationID: orderReservationID(order.ID),
		userID:        order.UserID,
	}
	if order.ID == 0 {
		return orderReservationPlan{}, fmt.Errorf("invalid order")
	}
	quantityUnit := order.QuantityUnit
	if quantityUnit == 0 {
		quantityUnit = engine.QuantityUnitBase
	}
	assets, err := assetsForMarket(market)
	if err != nil {
		return orderReservationPlan{}, err
	}
	plan.baseCurrency = assets.Base
	plan.quoteCurrency = assets.Quote

	currency := assets.Base
	scale := assets.BaseScale
	if order.Bid {
		currency = assets.Quote
		scale = assets.QuoteScale
	}

	var amount account.Amount
	switch orderType {
	case LimitOrder:
		if quantityUnit != engine.QuantityUnitBase {
			return orderReservationPlan{}, fmt.Errorf("quote quantity limit orders are not supported")
		}
		if order.Bid {
			amount, err = scaledProduct(price, order.Size, assets.Rules, assets.QuoteScale)
		} else {
			amount, err = scaledQuantity(order.Size, assets.Rules.QtyScale, scale)
		}
	case MarketOrder:
		if order.Bid {
			if quantityUnit == engine.QuantityUnitQuote {
				amount, err = scaledQuoteQuantity(order.Size, assets.Rules.QuoteScale, scale)
			} else if order.ProtectionPrice > 0 {
				amount, err = scaledProduct(
					order.ProtectionPrice,
					order.Size,
					assets.Rules,
					assets.QuoteScale,
				)
			} else {
				amount, err = marketBuyQuoteAmount(
					orderbook,
					order.Size,
					assets.Rules,
					assets.QuoteScale,
				)
			}
		} else {
			amount, err = scaledQuantity(order.Size, assets.Rules.QtyScale, scale)
		}
	default:
		return orderReservationPlan{}, fmt.Errorf("invalid order type")
	}
	if err != nil {
		return orderReservationPlan{}, err
	}
	plan.currency = currency
	plan.amount = amount
	return plan, nil
}

func (ex *Exchange) reserveOrderFunds(
	ctx context.Context,
	market Market,
	orderType OrderType,
	price engine.PriceTicks,
	order engine.OrderSpec,
	orderbook *engine.Orderbook,
) (string, error) {
	plan, err := prepareOrderReservation(market, orderType, price, order, orderbook)
	if err != nil {
		return "", err
	}
	if err := ex.ensureAssetsCached(
		ctx,
		plan.userID,
		plan.baseCurrency,
		plan.quoteCurrency,
	); err != nil {
		return "", err
	}
	if plan.amount == 0 {
		return "", nil
	}
	if err := ex.accounts.Reserve(
		ctx,
		plan.reservationID,
		plan.userID,
		plan.currency,
		plan.amount,
	); err != nil {
		return "", err
	}
	return plan.reservationID, nil
}

func (ex *Exchange) releaseOrderReservation(ctx context.Context, reservationID string) (account.Amount, error) {
	if strings.TrimSpace(reservationID) == "" {
		return 0, nil
	}
	return ex.accounts.ReleaseReservation(ctx, reservationID)
}

func (ex *Exchange) releaseReservationAfterFailure(ctx context.Context, reservationID string) {
	releaseCtx := ctx
	if releaseCtx == nil || releaseCtx.Err() != nil {
		var cancel context.CancelFunc
		releaseCtx, cancel = context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
	}
	if _, err := ex.releaseOrderReservation(releaseCtx, reservationID); err != nil {
		logrus.WithError(err).WithField("reservationID", reservationID).Error("failed to release rejected order reservation")
	}
}

func (ex *Exchange) seedDemoAccounts(ctx context.Context) {
	demoAmount := demoAccountTarget()
	currencies := seedCurrencies(ex.orderbooks)
	for _, userID := range demoUserIDs() {
		if err := ex.users.EnsureSystemUser(ctx, userID, "soak"); err != nil {
			logrus.WithError(err).WithField("userID", userID).Error("failed to ensure demo user")
			continue
		}
		const ensureBatchSize = 128
		for start := 0; start < len(currencies); start += ensureBatchSize {
			end := min(start+ensureBatchSize, len(currencies))
			balances, err := ex.accounts.EnsureAccounts(ctx, userID, currencies[start:end]...)
			if err != nil {
				logrus.WithError(err).WithFields(logrus.Fields{
					"userID": userID,
					"start":  start,
					"end":    end,
				}).Error("failed to create demo account batch")
				continue
			}
			ex.rememberEnsuredAssets(userID, currencies[start:end])
			for index := start; index < end; index++ {
				currency := currencies[index]
				balance := balances[index-start]
				if balance.Total() >= demoAmount {
					continue
				}
				topUp := demoAmount - balance.Total()
				if _, err := ex.accounts.Deposit(ctx, userID, currency, topUp); err != nil {
					logrus.WithError(err).WithFields(logrus.Fields{
						"userID":   userID,
						"currency": currency,
						"target":   demoAmount,
						"topUp":    topUp,
					}).Error("failed to seed demo account")
				}
			}
		}
	}
}

func seedCurrencies(books map[Market]*engine.Orderbook) []string {
	seen := map[string]struct{}{
		assetBTC:  {},
		assetETH:  {},
		assetUSDT: {},
	}
	if envBoolOrDefault("EXCHANGE_SEED_MARKET_ASSETS", true) {
		for market := range books {
			pair, err := marketmodel.ParseName(string(market))
			if err != nil {
				continue
			}
			seen[pair.Base] = struct{}{}
			seen[pair.Quote] = struct{}{}
		}
	}
	currencies := make([]string, 0, len(seen))
	for currency := range seen {
		currencies = append(currencies, currency)
	}
	sort.Strings(currencies)
	return currencies
}

func demoUserIDs() []int64 {
	count := demoUserCount()
	if count == 0 {
		return []int64{7, 8, 666}
	}
	users := make([]int64, 0, count)
	start := int64(1000)
	if value := strings.TrimSpace(os.Getenv("EXCHANGE_SOAK_USER_START_ID")); value != "" {
		if parsed, err := strconv.ParseInt(value, 10, 64); err == nil && parsed > 0 {
			start = parsed
		} else {
			logrus.WithError(err).WithField("value", value).Error("invalid EXCHANGE_SOAK_USER_START_ID; using default")
		}
	}
	for i := 0; i < count; i++ {
		users = append(users, start+int64(i))
	}
	return users
}

func demoUserCount() int {
	value := strings.TrimSpace(os.Getenv("EXCHANGE_SOAK_USER_COUNT"))
	if value == "" {
		return 0
	}
	parsed, err := strconv.Atoi(value)
	if err != nil || parsed < 0 || parsed > 10_000 {
		logrus.WithError(err).WithField("value", value).Error("invalid EXCHANGE_SOAK_USER_COUNT; disabling extra users")
		return 0
	}
	return parsed
}

func demoAccountTarget() account.Amount {
	const defaultTarget = account.Amount(1_000_000_000_000_000_000)
	value := strings.TrimSpace(os.Getenv("EXCHANGE_DEMO_ACCOUNT_BALANCE"))
	if value == "" {
		return defaultTarget
	}
	parsed, err := strconv.ParseInt(value, 10, 64)
	if err != nil || parsed <= 0 {
		logrus.WithError(err).WithField("value", value).Error("invalid EXCHANGE_DEMO_ACCOUNT_BALANCE; using default")
		return defaultTarget
	}
	return account.Amount(parsed)
}

func marketBuyQuoteAmount(
	orderbook *engine.Orderbook,
	size engine.QtyLots,
	rules engine.MarketRules,
	quoteAssetScale uint8,
) (account.Amount, error) {
	remaining := int64(size)
	total := int64(0)
	for _, level := range orderbook.Asks() {
		if remaining == 0 {
			break
		}
		if level.TotalVolume <= 0 {
			continue
		}
		take := int64(level.TotalVolume)
		if take > remaining {
			take = remaining
		}
		quoteUnits, err := fixedpoint.MulDivRound(
			int64(level.Price),
			take,
			rules.PriceScale,
			rules.QtyScale,
			rules.QuoteScale,
		)
		if err != nil {
			return 0, err
		}
		total, err = fixedpoint.AddInt64(total, quoteUnits)
		if err != nil {
			return 0, err
		}
		remaining -= take
	}
	if total == 0 {
		return 0, nil
	}
	return scaledQuoteQuantity(engine.QtyLots(total), rules.QuoteScale, quoteAssetScale)
}

func scaledProduct(
	price engine.PriceTicks,
	quantity engine.QtyLots,
	rules engine.MarketRules,
	quoteAssetScale uint8,
) (account.Amount, error) {
	quoteUnits, err := fixedpoint.MulDivRound(
		int64(price),
		int64(quantity),
		rules.PriceScale,
		rules.QtyScale,
		rules.QuoteScale,
	)
	if err != nil {
		return 0, account.ErrInvalidAmount
	}
	return scaledQuoteQuantity(engine.QtyLots(quoteUnits), rules.QuoteScale, quoteAssetScale)
}

func scaledQuantity(quantity engine.QtyLots, fromScale uint8, toScale uint8) (account.Amount, error) {
	return rescaleAmount(int64(quantity), fromScale, toScale)
}

func scaledQuoteQuantity(
	quantity engine.QtyLots,
	fromScale uint8,
	toScale uint8,
) (account.Amount, error) {
	return rescaleAmount(int64(quantity), fromScale, toScale)
}

func rescaleAmount(value int64, fromScale uint8, toScale uint8) (account.Amount, error) {
	scaled, err := fixedpoint.Rescale(value, fromScale, toScale)
	if err != nil || scaled <= 0 {
		return 0, account.ErrInvalidAmount
	}
	return account.Amount(scaled), nil
}

func applyBPS(price engine.PriceTicks, bps int64, roundUp bool) engine.PriceTicks {
	numerator := new(big.Int).Mul(big.NewInt(int64(price)), big.NewInt(bps))
	quotient := new(big.Int)
	remainder := new(big.Int)
	quotient.QuoRem(numerator, big.NewInt(10_000), remainder)
	if roundUp && remainder.Sign() > 0 {
		quotient.Add(quotient, big.NewInt(1))
	}
	if !quotient.IsInt64() {
		return 0
	}
	return engine.PriceTicks(quotient.Int64())
}

func roundPriceToTick(price engine.PriceTicks, tick engine.PriceTicks, roundUp bool) engine.PriceTicks {
	if price <= 0 || tick <= 0 {
		return 0
	}
	remainder := price % tick
	if remainder == 0 {
		return price
	}
	if roundUp {
		return price + tick - remainder
	}
	return price - remainder
}

func defaultMarketRules() engine.MarketRules {
	return engine.DefaultMarketRules()
}
