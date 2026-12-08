package httpapi

import (
	"context"
	"fmt"
	"math"
	"math/big"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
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
	BaseScale  int64
	QuoteScale int64
}

func assetsForMarket(market Market) (marketAssets, error) {
	switch market {
	case MarketETH:
		return marketAssets{
			Base:       assetETH,
			Quote:      assetUSDT,
			BaseScale:  100_000_000,
			QuoteScale: 1_000_000,
		}, nil
	case MarketBTC:
		return marketAssets{
			Base:       assetBTC,
			Quote:      assetUSDT,
			BaseScale:  100_000_000,
			QuoteScale: 1_000_000,
		}, nil
	default:
		return marketAssets{}, fmt.Errorf("market not found")
	}
}

func orderReservationID(id engine.OrderID) string {
	return "order:" + id.String()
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

func resolvedMarketProtection(orderbook *engine.Orderbook, bid bool, requested float64) float64 {
	if requested > 0 {
		return requested
	}
	multiplier := 1 + float64(defaultMarketProtectionBPS)/10_000
	if bid {
		asks := orderbook.Asks()
		if len(asks) == 0 {
			return 0
		}
		return asks[0].Price * multiplier
	}
	bids := orderbook.Bids()
	if len(bids) == 0 {
		return 0
	}
	return bids[0].Price * (2 - multiplier)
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

func (ex *Exchange) reserveOrderFunds(
	ctx context.Context,
	market Market,
	orderType OrderType,
	price float64,
	order engine.OrderSpec,
	orderbook *engine.Orderbook,
) (string, error) {
	if order.ID == 0 {
		return "", fmt.Errorf("invalid order")
	}
	quantityUnit := order.QuantityUnit
	if quantityUnit == 0 {
		quantityUnit = engine.QuantityUnitBase
	}
	assets, err := assetsForMarket(market)
	if err != nil {
		return "", err
	}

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
			return "", fmt.Errorf("quote quantity limit orders are not supported")
		}
		if order.Bid {
			amount, err = scaledProduct(price, order.Size, scale)
		} else {
			amount, err = scaledValue(order.Size, scale)
		}
	case MarketOrder:
		if order.Bid {
			if quantityUnit == engine.QuantityUnitQuote {
				amount, err = scaledValue(order.Size, scale)
			} else if order.ProtectionPrice > 0 {
				amount, err = scaledProduct(order.ProtectionPrice, order.Size, scale)
			} else {
				amount, err = marketBuyQuoteAmount(orderbook, order.Size, scale)
			}
		} else {
			amount, err = scaledValue(order.Size, scale)
		}
	default:
		return "", fmt.Errorf("invalid order type")
	}
	if err != nil {
		return "", err
	}

	if _, err := ex.accounts.EnsureAccount(ctx, order.UserID, assets.Base); err != nil {
		return "", err
	}
	if _, err := ex.accounts.EnsureAccount(ctx, order.UserID, assets.Quote); err != nil {
		return "", err
	}
	if amount == 0 {
		return "", nil
	}

	reservationID := orderReservationID(order.ID)
	if err := ex.accounts.Reserve(ctx, reservationID, order.UserID, currency, amount); err != nil {
		return "", err
	}
	return reservationID, nil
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
	for _, userID := range demoUserIDs() {
		if err := ex.users.EnsureSystemUser(ctx, userID, "soak"); err != nil {
			logrus.WithError(err).WithField("userID", userID).Error("failed to ensure demo user")
			continue
		}
		for _, currency := range []string{assetBTC, assetETH, assetUSDT} {
			balance, err := ex.accounts.EnsureAccount(ctx, userID, currency)
			if err != nil {
				logrus.WithError(err).WithFields(logrus.Fields{
					"userID":   userID,
					"currency": currency,
				}).Error("failed to create demo account")
				continue
			}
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

func demoUserIDs() []int64 {
	users := []int64{7, 8, 666}
	count := demoUserCount()
	if count == 0 {
		return users
	}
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

func marketBuyQuoteAmount(orderbook *engine.Orderbook, size float64, scale int64) (account.Amount, error) {
	sizeRat, err := positiveFloatRat(size)
	if err != nil {
		return 0, err
	}

	remaining := new(big.Rat).Set(sizeRat)
	total := new(big.Rat)
	for _, level := range orderbook.Asks() {
		if remaining.Sign() == 0 {
			break
		}
		levelVolume := new(big.Rat).SetFloat64(level.TotalVolume)
		if levelVolume == nil || levelVolume.Sign() <= 0 {
			continue
		}
		take := new(big.Rat).Set(levelVolume)
		if take.Cmp(remaining) > 0 {
			take.Set(remaining)
		}
		price, err := positiveFloatRat(level.Price)
		if err != nil {
			return 0, err
		}
		notional := new(big.Rat).Mul(price, take)
		total.Add(total, notional)
		remaining.Sub(remaining, take)
	}
	if total.Sign() == 0 {
		return 0, nil
	}
	return scaledRat(total, scale)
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
