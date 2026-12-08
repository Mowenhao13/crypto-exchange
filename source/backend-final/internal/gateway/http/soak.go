package httpapi

import (
	"os"
	"strconv"
	"strings"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/fixedpoint"
	"github.com/sirupsen/logrus"
)

func configureSoakBypass(ex *Exchange) {
	if !soakBypassConfigured() {
		return
	}

	start := int64(1000)
	value := strings.TrimSpace(os.Getenv("EXCHANGE_SOAK_USER_START_ID"))
	if value != "" {
		parsed, err := strconv.ParseInt(value, 10, 64)
		if err != nil || parsed <= 0 {
			logrus.WithError(err).WithField("value", value).Error("invalid soak bypass start ID")
			return
		}
		start = parsed
	}
	count := demoUserCount()
	if count <= 0 {
		logrus.Error("soak account bypass requested without soak users")
		return
	}
	ex.soakBypassAccounts = true
	ex.soakUserStart = start
	ex.soakUserEnd = start + int64(count)
	logrus.WithFields(logrus.Fields{
		"user_start": ex.soakUserStart,
		"user_end":   ex.soakUserEnd,
	}).Warn("soak UDS account bypass enabled")
}

func soakBypassConfigured() bool {
	return strings.EqualFold(strings.TrimSpace(os.Getenv("EXCHANGE_SOAK_BYPASS_ACCOUNTS")), "true") &&
		strings.EqualFold(strings.TrimSpace(os.Getenv("DEPLOY_ENV")), "soak") &&
		demoUserCount() > 0
}

func (ex *Exchange) soakBypassUser(userID int64) bool {
	return ex.soakBypassAccounts &&
		userID >= ex.soakUserStart &&
		userID < ex.soakUserEnd
}

func (ex *Exchange) finalizeBypassTrades(trades []engine.TradeEvent) {
	ex.recordTrades(trades)
	for _, trade := range trades {
		if trade.AskOrder.Status == engine.OrderStatusFilled {
			ex.removeUserOrderReference(trade.AskOrder.ID, trade.AskOrder.UserID)
		}
		if trade.BidOrder.Status == engine.OrderStatusFilled {
			ex.removeUserOrderReference(trade.BidOrder.ID, trade.BidOrder.UserID)
		}
	}
}

func (ex *Exchange) recordTrades(trades []engine.TradeEvent) {
	if len(trades) == 0 {
		return
	}
	var quantity int64
	for _, trade := range trades {
		next, err := fixedpoint.AddInt64(quantity, int64(trade.Size))
		if err != nil {
			return
		}
		quantity = next
	}
	ex.tradeCount.Add(uint64(len(trades)))
	for {
		current := ex.tradeQuantityLots.Load()
		next, err := fixedpoint.AddInt64(current, quantity)
		if err != nil {
			return
		}
		if ex.tradeQuantityLots.CompareAndSwap(current, next) {
			return
		}
	}
}
