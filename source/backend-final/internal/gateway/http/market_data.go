package httpapi

import (
	"errors"
	"fmt"
	"net/http"
	"strconv"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/marketdata"
	"github.com/labstack/echo/v4"
)

func (ex *Exchange) handleMarketSnapshot(c echo.Context) error {
	if ex.marketData == nil {
		return c.JSON(http.StatusServiceUnavailable, APIError{Error: "market data unavailable"})
	}
	depth, err := requestedMarketDepth(c, ex.marketData)
	if err != nil {
		return c.JSON(http.StatusBadRequest, APIError{Error: err.Error()})
	}
	snapshot, ok := ex.marketData.Snapshot(c.Param("market"), depth)
	if !ok {
		return c.JSON(http.StatusNotFound, APIError{Error: "market not found"})
	}
	return c.JSON(http.StatusOK, snapshot.Wire())
}

func (ex *Exchange) handleMarketWebSocket(c echo.Context) error {
	if ex.marketData == nil {
		return c.JSON(http.StatusServiceUnavailable, APIError{Error: "market data unavailable"})
	}
	depth, err := requestedMarketDepth(c, ex.marketData)
	if err != nil {
		return c.JSON(http.StatusBadRequest, APIError{Error: err.Error()})
	}
	err = ex.marketData.ServeWebSocket(
		c.Response(),
		c.Request(),
		c.Param("market"),
		depth,
	)
	if errors.Is(err, marketdata.ErrUnknownMarket) {
		return nil
	}
	return err
}

func requestedMarketDepth(c echo.Context, aggregator *marketdata.Aggregator) (int, error) {
	value := c.QueryParam("depth")
	if value == "" {
		return aggregator.DefaultDepth(), nil
	}
	depth, err := strconv.Atoi(value)
	if err != nil || depth <= 0 {
		return 0, fmt.Errorf("depth must be a positive integer")
	}
	if depth > aggregator.MaxDepth() {
		return 0, fmt.Errorf("depth must not exceed %d", aggregator.MaxDepth())
	}
	return depth, nil
}
