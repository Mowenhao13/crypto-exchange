package httpapi

import (
	"errors"
	"net/http"
	"sort"
	"strconv"
	"strings"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/funding"
	userservice "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/user"
	"github.com/labstack/echo/v4"
)

type createUserRequest struct {
	Username string `json:"username"`
	Email    string `json:"email"`
	Password string `json:"password"`
}

type userResponse struct {
	ID        int64  `json:"id"`
	Username  string `json:"username"`
	Email     string `json:"email"`
	Status    string `json:"status"`
	CreatedAt int64  `json:"createdAt"`
}

type depositRequest struct {
	Amount string `json:"amount"`
}

type balanceResponse struct {
	Currency  string `json:"currency"`
	Available string `json:"available"`
	Frozen    string `json:"frozen"`
	Total     string `json:"total"`
	UpdatedAt int64  `json:"updatedAt"`
}

func (ex *Exchange) handleCreateUser(c echo.Context) error {
	var request createUserRequest
	if err := c.Bind(&request); err != nil {
		return c.JSON(http.StatusBadRequest, APIError{Error: "invalid request body"})
	}

	u, err := ex.users.Register(c.Request().Context(), userservice.CreateInput{
		Username: request.Username,
		Email:    request.Email,
		Password: request.Password,
	})
	if err != nil {
		return c.JSON(userHTTPStatus(err), APIError{Error: err.Error()})
	}
	return c.JSON(http.StatusCreated, newUserResponse(u))
}

func (ex *Exchange) handleGetUser(c echo.Context) error {
	userID, err := parsePositiveID(c.Param("userID"))
	if err != nil {
		return c.JSON(http.StatusBadRequest, APIError{Error: "invalid user id"})
	}
	if err := requireAuthenticatedUser(c, userID); err != nil {
		return err
	}

	u, err := ex.users.Get(c.Request().Context(), userID)
	if err != nil {
		return c.JSON(userHTTPStatus(err), APIError{Error: err.Error()})
	}
	return c.JSON(http.StatusOK, newUserResponse(u))
}

func (ex *Exchange) handleGetUserAccounts(c echo.Context) error {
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

	balances, err := ex.accounts.ListBalances(c.Request().Context(), userID)
	if err != nil {
		return c.JSON(accountHTTPStatus(err), APIError{Error: err.Error()})
	}
	sort.Slice(balances, func(i, j int) bool {
		return balances[i].Currency < balances[j].Currency
	})

	response := make([]balanceResponse, len(balances))
	for i, balance := range balances {
		response[i] = newBalanceResponse(balance)
	}
	return c.JSON(http.StatusOK, response)
}

func (ex *Exchange) handleDeposit(c echo.Context) error {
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

	var request depositRequest
	if err := c.Bind(&request); err != nil {
		return c.JSON(http.StatusBadRequest, APIError{Error: "invalid request body"})
	}
	amount, err := strconv.ParseInt(strings.TrimSpace(request.Amount), 10, 64)
	if err != nil || amount <= 0 {
		return c.JSON(http.StatusBadRequest, APIError{Error: account.ErrInvalidAmount.Error()})
	}

	fundingRequest, err := ex.funding.Deposit(c.Request().Context(), funding.DepositInput{
		UserID:         userID,
		Currency:       c.Param("currency"),
		Amount:         amount,
		IdempotencyKey: idempotencyKey(c),
	})
	if err != nil {
		return c.JSON(fundingHTTPStatus(err), APIError{Error: err.Error()})
	}
	if fundingRequest.Status != funding.StatusCompleted {
		return c.JSON(http.StatusAccepted, newFundingResponse(fundingRequest))
	}

	balance, err := ex.accounts.Balance(
		c.Request().Context(),
		userID,
		fundingRequest.Currency,
	)
	if err != nil {
		return c.JSON(accountHTTPStatus(err), APIError{Error: err.Error()})
	}
	return c.JSON(http.StatusOK, newBalanceResponse(balance))
}

func newUserResponse(u userservice.User) userResponse {
	return userResponse{
		ID:        u.ID,
		Username:  u.Username,
		Email:     u.Email,
		Status:    u.Status.String(),
		CreatedAt: u.CreatedAt,
	}
}

func newBalanceResponse(balance account.BalanceSnapshot) balanceResponse {
	return balanceResponse{
		Currency:  balance.Currency,
		Available: strconv.FormatInt(int64(balance.Available), 10),
		Frozen:    strconv.FormatInt(int64(balance.Frozen), 10),
		Total:     strconv.FormatInt(int64(balance.Total()), 10),
		UpdatedAt: balance.UpdatedAt,
	}
}

func parsePositiveID(value string) (int64, error) {
	id, err := strconv.ParseInt(value, 10, 64)
	if err != nil || id <= 0 {
		return 0, errors.New("invalid id")
	}
	return id, nil
}

func userHTTPStatus(err error) int {
	switch {
	case errors.Is(err, userservice.ErrNotFound):
		return http.StatusNotFound
	case errors.Is(err, userservice.ErrUsernameTaken), errors.Is(err, userservice.ErrEmailTaken):
		return http.StatusConflict
	default:
		return http.StatusBadRequest
	}
}

func accountHTTPStatus(err error) int {
	switch {
	case errors.Is(err, account.ErrAccountNotFound):
		return http.StatusNotFound
	case errors.Is(err, account.ErrInsufficientFunds), errors.Is(err, account.ErrInsufficientFrozen):
		return http.StatusConflict
	default:
		return http.StatusBadRequest
	}
}
