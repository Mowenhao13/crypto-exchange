package httpapi

import (
	"errors"
	"net/http"
	"strconv"
	"strings"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/funding"
	"github.com/labstack/echo/v4"
)

const idempotencyHeader = "Idempotency-Key"

type initiateDepositRequest struct {
	Currency string `json:"currency"`
	Amount   string `json:"amount"`
	Network  string `json:"network"`
}

type initiateWithdrawalRequest struct {
	Currency    string `json:"currency"`
	Amount      string `json:"amount"`
	Network     string `json:"network"`
	Destination string `json:"destination"`
}

type fundingRequestResponse struct {
	ID                string `json:"id"`
	Kind              string `json:"kind"`
	UserID            int64  `json:"userId"`
	Currency          string `json:"currency"`
	Amount            string `json:"amount"`
	Network           string `json:"network"`
	Destination       string `json:"destination,omitempty"`
	Status            string `json:"status"`
	Provider          string `json:"provider"`
	ProviderReference string `json:"providerReference,omitempty"`
	FailureReason     string `json:"failureReason,omitempty"`
	CreatedAt         int64  `json:"createdAt"`
	UpdatedAt         int64  `json:"updatedAt"`
}

func (ex *Exchange) handleInitiateDeposit(c echo.Context) error {
	userID, err := parsePositiveID(c.Param("userID"))
	if err != nil {
		return c.JSON(http.StatusBadRequest, APIError{Error: "invalid user id"})
	}
	if err := requireAuthenticatedUser(c, userID); err != nil {
		return err
	}
	if _, err := ex.users.Get(c.Request().Context(), userID); err != nil {
		return c.JSON(userHTTPStatus(err), APIError{Error: err.Error()})
	}

	var request initiateDepositRequest
	if err := c.Bind(&request); err != nil {
		return c.JSON(http.StatusBadRequest, APIError{Error: "invalid request body"})
	}
	amount, err := parseRequestAmount(request.Amount)
	if err != nil {
		return c.JSON(http.StatusBadRequest, APIError{Error: err.Error()})
	}
	key, err := requiredIdempotencyKey(c)
	if err != nil {
		return c.JSON(http.StatusBadRequest, APIError{Error: err.Error()})
	}
	result, err := ex.funding.Deposit(c.Request().Context(), funding.DepositInput{
		UserID:         userID,
		Currency:       request.Currency,
		Amount:         amount,
		Network:        request.Network,
		IdempotencyKey: key,
	})
	if err != nil {
		return c.JSON(fundingHTTPStatus(err), APIError{Error: err.Error()})
	}
	return c.JSON(http.StatusAccepted, newFundingResponse(result))
}

func (ex *Exchange) handleInitiateWithdrawal(c echo.Context) error {
	userID, err := parsePositiveID(c.Param("userID"))
	if err != nil {
		return c.JSON(http.StatusBadRequest, APIError{Error: "invalid user id"})
	}
	if err := requireAuthenticatedUser(c, userID); err != nil {
		return err
	}
	if _, err := ex.users.Get(c.Request().Context(), userID); err != nil {
		return c.JSON(userHTTPStatus(err), APIError{Error: err.Error()})
	}

	var request initiateWithdrawalRequest
	if err := c.Bind(&request); err != nil {
		return c.JSON(http.StatusBadRequest, APIError{Error: "invalid request body"})
	}
	amount, err := parseRequestAmount(request.Amount)
	if err != nil {
		return c.JSON(http.StatusBadRequest, APIError{Error: err.Error()})
	}
	key, err := requiredIdempotencyKey(c)
	if err != nil {
		return c.JSON(http.StatusBadRequest, APIError{Error: err.Error()})
	}
	result, err := ex.funding.Withdraw(c.Request().Context(), funding.WithdrawalInput{
		UserID:         userID,
		Currency:       request.Currency,
		Amount:         amount,
		Network:        request.Network,
		Destination:    request.Destination,
		IdempotencyKey: key,
	})
	if err != nil {
		return c.JSON(fundingHTTPStatus(err), APIError{Error: err.Error()})
	}
	return c.JSON(http.StatusAccepted, newFundingResponse(result))
}

func (ex *Exchange) handleListFundingRequests(c echo.Context) error {
	userID, err := parsePositiveID(c.Param("userID"))
	if err != nil {
		return c.JSON(http.StatusBadRequest, APIError{Error: "invalid user id"})
	}
	if err := requireAuthenticatedUser(c, userID); err != nil {
		return err
	}
	if _, err := ex.users.Get(c.Request().Context(), userID); err != nil {
		return c.JSON(userHTTPStatus(err), APIError{Error: err.Error()})
	}

	requests, err := ex.funding.List(c.Request().Context(), userID)
	if err != nil {
		return c.JSON(fundingHTTPStatus(err), APIError{Error: err.Error()})
	}
	response := make([]fundingRequestResponse, len(requests))
	for i, request := range requests {
		response[i] = newFundingResponse(request)
	}
	return c.JSON(http.StatusOK, response)
}

func (ex *Exchange) handleGetFundingRequest(c echo.Context) error {
	userID, err := parsePositiveID(c.Param("userID"))
	if err != nil {
		return c.JSON(http.StatusBadRequest, APIError{Error: "invalid user id"})
	}
	if err := requireAuthenticatedUser(c, userID); err != nil {
		return err
	}
	if _, err := ex.users.Get(c.Request().Context(), userID); err != nil {
		return c.JSON(userHTTPStatus(err), APIError{Error: err.Error()})
	}

	request, err := ex.funding.Get(c.Request().Context(), c.Param("requestID"))
	if err != nil {
		return c.JSON(fundingHTTPStatus(err), APIError{Error: err.Error()})
	}
	if request.UserID != userID {
		return c.JSON(http.StatusNotFound, APIError{Error: funding.ErrNotFound.Error()})
	}
	return c.JSON(http.StatusOK, newFundingResponse(request))
}

func newFundingResponse(request funding.Request) fundingRequestResponse {
	return fundingRequestResponse{
		ID:                request.ID,
		Kind:              string(request.Kind),
		UserID:            request.UserID,
		Currency:          request.Currency,
		Amount:            strconv.FormatInt(request.Amount, 10),
		Network:           request.Network,
		Destination:       request.Destination,
		Status:            string(request.Status),
		Provider:          request.Provider,
		ProviderReference: request.ProviderReference,
		FailureReason:     request.FailureReason,
		CreatedAt:         request.CreatedAt,
		UpdatedAt:         request.UpdatedAt,
	}
}

func parseRequestAmount(value string) (int64, error) {
	amount, err := strconv.ParseInt(strings.TrimSpace(value), 10, 64)
	if err != nil || amount <= 0 {
		return 0, funding.ErrInvalidAmount
	}
	return amount, nil
}

func idempotencyKey(c echo.Context) string {
	return strings.TrimSpace(c.Request().Header.Get(idempotencyHeader))
}

func requiredIdempotencyKey(c echo.Context) (string, error) {
	key := idempotencyKey(c)
	if key == "" {
		return "", funding.ErrIdempotencyRequired
	}
	return key, nil
}

func fundingHTTPStatus(err error) int {
	switch {
	case errors.Is(err, funding.ErrNotFound):
		return http.StatusNotFound
	case errors.Is(err, funding.ErrAlreadyExists),
		errors.Is(err, funding.ErrConcurrentUpdate),
		errors.Is(err, funding.ErrInvalidTransition),
		errors.Is(err, funding.ErrIdempotencyConflict),
		errors.Is(err, account.ErrInsufficientFunds),
		errors.Is(err, account.ErrInsufficientFrozen),
		errors.Is(err, account.ErrOperationConflict):
		return http.StatusConflict
	case errors.Is(err, account.ErrAccountNotFound):
		return http.StatusNotFound
	case errors.Is(err, funding.ErrCustodyUnavailable):
		return http.StatusBadGateway
	case errors.Is(err, funding.ErrInvalidUserID),
		errors.Is(err, funding.ErrInvalidCurrency),
		errors.Is(err, funding.ErrInvalidAmount),
		errors.Is(err, funding.ErrInvalidNetwork),
		errors.Is(err, funding.ErrInvalidDestination),
		errors.Is(err, funding.ErrInvalidIdempotency),
		errors.Is(err, funding.ErrIdempotencyRequired):
		return http.StatusBadRequest
	default:
		return http.StatusInternalServerError
	}
}
