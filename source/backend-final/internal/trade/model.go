package trade

import (
	"errors"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
)

const (
	EventVersion = 1
	AmountScale  = 8
)

type Side string

const (
	SideBuy  Side = "BUY"
	SideSell Side = "SELL"
)

type Role string

const (
	RoleMaker Role = "MAKER"
	RoleTaker Role = "TAKER"
)

// Event is the immutable Kafka payload shared by all trade consumers.
type Event struct {
	Version       int    `json:"version"`
	TradeID       uint64 `json:"trade_id"`
	Symbol        string `json:"symbol"`
	Price         string `json:"price"`
	Qty           string `json:"qty"`
	QuoteQty      string `json:"quote_qty"`
	MakerUserID   int64  `json:"maker_user_id"`
	MakerOrderID  uint64 `json:"maker_order_id"`
	TakerUserID   int64  `json:"taker_user_id"`
	TakerOrderID  uint64 `json:"taker_order_id"`
	AggressorSide Side   `json:"aggressor_side"`
	CreatedAt     int64  `json:"created_at_unix_micros"`
}

type MarketTrade struct {
	TradeID      uint64
	Symbol       string
	Price        string
	Qty          string
	QuoteQty     string
	MakerOrderID uint64
	TakerOrderID uint64
	Aggressor    Side
	CreatedAt    time.Time
}

type UserTrade struct {
	UserID    int64
	TradeID   uint64
	OrderID   uint64
	Symbol    string
	Side      Side
	Role      Role
	Price     string
	Qty       string
	QuoteQty  string
	Fee       string
	FeeAsset  string
	CreatedAt int64
}

var (
	ErrInvalidEvent        = errors.New("invalid trade event")
	ErrUnsupportedEvent    = errors.New("unsupported trade event")
	ErrIdempotencyConflict = errors.New("trade idempotency conflict")
)

// FromEngine converts the matching-core event into a stable persistence DTO.
// TradeID must already be assigned and persisted before this conversion.
func FromEngine(event engine.Event) (Event, error) {
	if event.Kind != engine.EventKindTrade {
		return Event{}, fmt.Errorf("%w: kind=%s", ErrUnsupportedEvent, event.Kind)
	}

	symbol, err := canonicalSymbol(event.Market)
	if err != nil {
		return Event{}, err
	}
	tradeEvent := event.Trade
	if tradeEvent.TradeID == 0 {
		return Event{}, fmt.Errorf("%w: trade_id is zero", ErrInvalidEvent)
	}
	if tradeEvent.Timestamp <= 0 {
		return Event{}, fmt.Errorf("%w: created_at is invalid", ErrInvalidEvent)
	}
	if tradeEvent.Size <= 0 || math.IsNaN(tradeEvent.Size) || math.IsInf(tradeEvent.Size, 0) {
		return Event{}, fmt.Errorf("%w: qty is invalid", ErrInvalidEvent)
	}
	if tradeEvent.Price <= 0 || math.IsNaN(tradeEvent.Price) || math.IsInf(tradeEvent.Price, 0) {
		return Event{}, fmt.Errorf("%w: price is invalid", ErrInvalidEvent)
	}

	ask := tradeEvent.AskOrder
	bid := tradeEvent.BidOrder
	maker := ask
	taker := bid
	aggressor := SideBuy
	if !tradeEvent.AggressorBid {
		maker = bid
		taker = ask
		aggressor = SideSell
	}
	if maker.ID == 0 || taker.ID == 0 || maker.UserID <= 0 || taker.UserID <= 0 {
		return Event{}, fmt.Errorf("%w: maker/taker identity is invalid", ErrInvalidEvent)
	}

	converted := Event{
		Version:       EventVersion,
		TradeID:       tradeEvent.TradeID,
		Symbol:        symbol,
		Price:         fixedDecimal(tradeEvent.Price),
		Qty:           fixedDecimal(tradeEvent.Size),
		QuoteQty:      fixedDecimal(tradeEvent.Price * tradeEvent.Size),
		MakerUserID:   maker.UserID,
		MakerOrderID:  maker.ID.Uint64(),
		TakerUserID:   taker.UserID,
		TakerOrderID:  taker.ID.Uint64(),
		AggressorSide: aggressor,
		CreatedAt:     engineTimestampMicros(tradeEvent.Timestamp),
	}
	if err := converted.Validate(); err != nil {
		return Event{}, err
	}
	return converted, nil
}

func (e Event) Validate() error {
	if e.Version != EventVersion {
		return fmt.Errorf("%w: version=%d", ErrInvalidEvent, e.Version)
	}
	if e.TradeID == 0 || e.MakerOrderID == 0 || e.TakerOrderID == 0 {
		return fmt.Errorf("%w: trade/order id is zero", ErrInvalidEvent)
	}
	if e.MakerUserID <= 0 || e.TakerUserID <= 0 {
		return fmt.Errorf("%w: user id is invalid", ErrInvalidEvent)
	}
	if e.CreatedAt <= 0 {
		return fmt.Errorf("%w: created_at is invalid", ErrInvalidEvent)
	}
	if err := validateSymbol(e.Symbol); err != nil {
		return err
	}
	amounts := []struct {
		name  string
		value string
	}{
		{name: "price", value: e.Price},
		{name: "qty", value: e.Qty},
		{name: "quote_qty", value: e.QuoteQty},
	}
	for _, amount := range amounts {
		if !positiveDecimal(amount.value) {
			return fmt.Errorf("%w: %s is invalid", ErrInvalidEvent, amount.name)
		}
	}
	if !validSide(e.AggressorSide) {
		return fmt.Errorf("%w: aggressor side=%q", ErrInvalidEvent, e.AggressorSide)
	}
	return nil
}

func (e Event) MarketTrade() MarketTrade {
	createdAt := time.UnixMicro(e.CreatedAt).UTC()
	return MarketTrade{
		TradeID:      e.TradeID,
		Symbol:       e.Symbol,
		Price:        e.Price,
		Qty:          e.Qty,
		QuoteQty:     e.QuoteQty,
		MakerOrderID: e.MakerOrderID,
		TakerOrderID: e.TakerOrderID,
		Aggressor:    e.AggressorSide,
		CreatedAt:    createdAt,
	}
}

// UserTrades expands one public trade into exactly one Maker row and one Taker
// row. Fee fields are intentionally retained with zero-fee values.
func (e Event) UserTrades() [2]UserTrade {
	makerSide := SideSell
	if e.AggressorSide == SideSell {
		makerSide = SideBuy
	}
	takerSide := e.AggressorSide

	return [2]UserTrade{
		{
			UserID:    e.MakerUserID,
			TradeID:   e.TradeID,
			OrderID:   e.MakerOrderID,
			Symbol:    e.Symbol,
			Side:      makerSide,
			Role:      RoleMaker,
			Price:     e.Price,
			Qty:       e.Qty,
			QuoteQty:  e.QuoteQty,
			Fee:       "0",
			FeeAsset:  "",
			CreatedAt: e.CreatedAt,
		},
		{
			UserID:    e.TakerUserID,
			TradeID:   e.TradeID,
			OrderID:   e.TakerOrderID,
			Symbol:    e.Symbol,
			Side:      takerSide,
			Role:      RoleTaker,
			Price:     e.Price,
			Qty:       e.Qty,
			QuoteQty:  e.QuoteQty,
			Fee:       "0",
			FeeAsset:  "",
			CreatedAt: e.CreatedAt,
		},
	}
}

func fixedDecimal(value float64) string {
	formatted := strconv.FormatFloat(value, 'f', AmountScale, 64)
	if value > 0 && formatted == "0.00000000" {
		return "0.00000001"
	}
	return formatted
}

func engineTimestampMicros(timestamp int64) int64 {
	switch {
	case timestamp >= 100_000_000_000_000_000:
		return timestamp / int64(time.Microsecond/time.Nanosecond)
	case timestamp >= 100_000_000_000_000:
		return timestamp
	default:
		return timestamp * int64(time.Millisecond/time.Microsecond)
	}
}

func canonicalSymbol(market string) (string, error) {
	symbol := strings.ToUpper(strings.TrimSpace(market))
	symbol = strings.NewReplacer("-", "", "/", "", "_", "").Replace(symbol)
	if len(symbol) >= 3 && len(symbol) < 6 {
		symbol += "USDT"
	}
	if err := validateSymbol(symbol); err != nil {
		return "", err
	}
	return symbol, nil
}

func validateSymbol(symbol string) error {
	if len(symbol) < 6 || len(symbol) > 32 {
		return fmt.Errorf("%w: symbol length=%d", ErrInvalidEvent, len(symbol))
	}
	for _, char := range symbol {
		if char < 'A' || char > 'Z' {
			return fmt.Errorf("%w: symbol=%q", ErrInvalidEvent, symbol)
		}
	}
	return nil
}

func positiveDecimal(value string) bool {
	rat, ok := new(big.Rat).SetString(value)
	return ok && rat.Sign() > 0
}

func validSide(side Side) bool {
	return side == SideBuy || side == SideSell
}
