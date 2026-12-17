package distributed

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

// PlaceOrderRequest accepts the existing distributed Gateway contract and the
// legacy k6 aliases market/price/size where those can be mapped losslessly.
type PlaceOrderRequest struct {
	Symbol        string `json:"symbol"`
	Market        string `json:"market"`
	UserID        int64  `json:"user_id"`
	Type          string `json:"type"`
	Bid           bool   `json:"bid"`
	PriceTicks    int64  `json:"price_ticks"`
	QtyLots       int64  `json:"qty_lots"`
	ClientOrderID string `json:"client_order_id"`
}

func (r *PlaceOrderRequest) UnmarshalJSON(data []byte) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	var out PlaceOrderRequest
	var err error
	if out.Symbol, err = stringField(fields, "symbol"); err != nil {
		return fmt.Errorf("symbol: %w", err)
	}
	if out.Market, err = stringField(fields, "market"); err != nil {
		return fmt.Errorf("market: %w", err)
	}
	if out.UserID, err = int64Field(fields, "userId", "user_id"); err != nil {
		return fmt.Errorf("user_id: %w", err)
	}
	if out.Type, err = stringField(fields, "type"); err != nil {
		return fmt.Errorf("type: %w", err)
	}
	if out.Bid, err = boolField(fields, "bid"); err != nil {
		return fmt.Errorf("bid: %w", err)
	}
	if out.PriceTicks, err = int64Field(fields, "priceTicks", "price_ticks"); err != nil {
		return fmt.Errorf("price_ticks: %w", err)
	}
	if out.QtyLots, err = int64Field(fields, "qtyLots", "qty_lots"); err != nil {
		return fmt.Errorf("qty_lots: %w", err)
	}
	if out.ClientOrderID, err = stringField(fields, "clientOrderId", "client_order_id"); err != nil {
		return fmt.Errorf("client_order_id: %w", err)
	}
	if out.Symbol == "" {
		out.Symbol = strings.TrimSpace(out.Market)
	}
	if out.QtyLots == 0 {
		if out.QtyLots, err = int64Field(fields, "size"); err != nil {
			return fmt.Errorf("size: %w", err)
		}
	}
	if out.PriceTicks == 0 {
		if out.PriceTicks, err = int64Field(fields, "price"); err != nil {
			return fmt.Errorf("price: %w", err)
		}
	}
	*r = out
	return nil
}

func stringField(fields map[string]json.RawMessage, names ...string) (string, error) {
	raw := rawField(fields, names...)
	if len(raw) == 0 || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return "", nil
	}
	var value string
	if err := json.Unmarshal(raw, &value); err != nil {
		return "", fmt.Errorf("expected string: %w", err)
	}
	return value, nil
}

func int64Field(fields map[string]json.RawMessage, names ...string) (int64, error) {
	raw := rawField(fields, names...)
	if len(raw) == 0 || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return 0, nil
	}
	raw = bytes.TrimSpace(raw)
	if raw[0] == '"' {
		var value string
		if err := json.Unmarshal(raw, &value); err != nil {
			return 0, err
		}
		n, err := strconv.ParseInt(strings.TrimSpace(value), 10, 64)
		if err != nil {
			return 0, fmt.Errorf("invalid integer %q: %w", value, err)
		}
		return n, nil
	}
	var number json.Number
	if err := json.Unmarshal(raw, &number); err != nil {
		return 0, err
	}
	n, err := strconv.ParseInt(number.String(), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid integer %q: %w", number.String(), err)
	}
	return n, nil
}

func boolField(fields map[string]json.RawMessage, names ...string) (bool, error) {
	raw := rawField(fields, names...)
	if len(raw) == 0 || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return false, nil
	}
	var value bool
	if err := json.Unmarshal(raw, &value); err != nil {
		return false, err
	}
	return value, nil
}

func rawField(fields map[string]json.RawMessage, names ...string) json.RawMessage {
	for key, raw := range fields {
		normalized := normalizeField(key)
		for _, name := range names {
			if normalized == normalizeField(name) {
				return raw
			}
		}
	}
	return nil
}

func normalizeField(value string) string {
	return strings.Map(func(r rune) rune {
		switch r {
		case '_', '-':
			return -1
		default:
			return r
		}
	}, strings.ToLower(value))
}

// Validate checks request shape before reaching matching-core.
func (r PlaceOrderRequest) Validate() error {
	if strings.TrimSpace(r.Symbol) == "" {
		return fmt.Errorf("symbol and positive qty_lots are required")
	}
	if r.QtyLots <= 0 {
		return fmt.Errorf("symbol and positive qty_lots are required")
	}
	if r.PriceTicks < 0 {
		return fmt.Errorf("price_ticks must be non-negative")
	}
	if len(r.ClientOrderID) > 128 {
		return fmt.Errorf("client_order_id too long")
	}
	return nil
}

// CancelOrderRequest is the query/path DTO for DELETE /order/:id.
type CancelOrderRequest struct {
	OrderID uint64
	Symbol  string
}
