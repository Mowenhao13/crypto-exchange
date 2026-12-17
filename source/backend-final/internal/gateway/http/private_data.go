package httpapi

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/auth"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/funding"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/privatedata"
	"github.com/sirupsen/logrus"
)

func (ex *Exchange) handlePrivateWebSocket(c Context) error {
	if ex.privateData == nil {
		c.Reject(http.StatusServiceUnavailable, "private data unavailable")
		return nil
	}

	principal, err := ex.authenticatePrivateWebSocket(c)
	if err != nil {
		c.Reject(http.StatusUnauthorized, err.Error())
		return nil
	}
	topics, err := privatedata.ParseTopics(c.QueryParam("topics"))
	if err != nil {
		c.Reject(http.StatusBadRequest, err.Error())
		return nil
	}
	if err := authorizePrivateTopics(principal, topics); err != nil {
		c.Reject(http.StatusForbidden, "permission denied")
		return nil
	}

	err = ex.privateData.ServeWebSocket(
		c.Response(),
		c.Request(),
		principal.UserID,
		topics,
	)
	if errors.Is(err, privatedata.ErrInvalidUserID) {
		c.Reject(http.StatusUnauthorized, "unauthorized")
		return nil
	}
	return err
}

func (ex *Exchange) authenticatePrivateWebSocket(c Context) (auth.Principal, error) {
	if token := strings.TrimSpace(c.QueryParam("access_token")); token != "" {
		return ex.authService.AuthenticateSession(c.Request().Context(), token)
	}
	return ex.authenticate(c)
}

func authorizePrivateTopics(principal auth.Principal, topics privatedata.TopicSet) error {
	if (topics.Contains(privatedata.TopicOrders) || topics.Contains(privatedata.TopicTrades)) &&
		!principal.HasPermission(auth.PermissionOrderRead) {
		return errors.New("order read permission required")
	}
	if (topics.Contains(privatedata.TopicBalances) || topics.Contains(privatedata.TopicWithdrawals)) &&
		!principal.HasPermission(auth.PermissionAccountRead) {
		return errors.New("account read permission required")
	}
	return nil
}

type privateFundingObserver struct {
	hub      *privatedata.Hub
	accounts *account.Service
}

func (o *privateFundingObserver) RequestUpdated(ctx context.Context, request funding.Request) {
	if o == nil || o.hub == nil {
		return
	}
	o.hub.PublishWithdrawal(request)
	if request.Status == funding.StatusPending || o.accounts == nil {
		return
	}

	balance, err := o.accounts.Balance(ctx, request.UserID, request.Currency)
	if err != nil {
		logrus.WithError(err).WithFields(logrus.Fields{
			"userID":    request.UserID,
			"currency":  request.Currency,
			"requestID": request.ID,
		}).Warn("load funding balance for private stream")
		return
	}
	o.hub.PublishBalance(balance)
}

func (ex *Exchange) setFundingService(service *funding.Service) {
	ex.funding = service
	if service == nil || ex.privateData == nil {
		return
	}
	service.SetObserver(&privateFundingObserver{
		hub:      ex.privateData,
		accounts: ex.accounts,
	})
}
