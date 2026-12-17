package trade

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/fixedpoint"
)

var canonicalSymbolReplacer = strings.NewReplacer("-", "", "/", "", "_", "")

const (
	EventVersion = 3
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
	Epoch         uint64 `json:"epoch,omitempty"`
	ShardID       string `json:"shard_id,omitempty"`
	TradeID       uint64 `json:"trade_id"`
	Symbol        string `json:"symbol"`
	Price         string `json:"price"`
	Qty           string `json:"qty"`
	QuoteQty      string `json:"quote_qty"`
	PriceTicks    string `json:"price_ticks"`
	QtyLots       string `json:"qty_lots"`
	QuoteUnits    string `json:"quote_units"`
	PriceScale    uint8  `json:"price_scale"`
	QtyScale      uint8  `json:"qty_scale"`
	QuoteScale    uint8  `json:"quote_scale"`
	ScaleVersion  uint32 `json:"scale_version"`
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
	PriceTicks   engine.PriceTicks
	QtyLots      engine.QtyLots
	QuoteUnits   engine.QuoteUnits
	PriceScale   uint8
	QtyScale     uint8
	QuoteScale   uint8
	ScaleVersion uint32
	MakerOrderID uint64
	TakerOrderID uint64
	Aggressor    Side
	CreatedAt    time.Time
}

type UserTrade struct {
	UserID       int64
	TradeID      uint64
	OrderID      uint64
	Symbol       string
	Side         Side
	Role         Role
	PriceTicks   engine.PriceTicks
	QtyLots      engine.QtyLots
	QuoteUnits   engine.QuoteUnits
	PriceScale   uint8
	QtyScale     uint8
	QuoteScale   uint8
	ScaleVersion uint32
	FeeUnits     string
	FeeAsset     string
	CreatedAt    int64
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
	if tradeEvent.Size <= 0 {
		return Event{}, fmt.Errorf("%w: qty is invalid", ErrInvalidEvent)
	}
	if tradeEvent.Price <= 0 {
		return Event{}, fmt.Errorf("%w: price is invalid", ErrInvalidEvent)
	}
	if tradeEvent.QuoteUnits <= 0 {
		return Event{}, fmt.Errorf("%w: quote qty is invalid", ErrInvalidEvent)
	}
	if event.PriceScale > fixedpoint.MaxScale ||
		event.QtyScale > fixedpoint.MaxScale ||
		event.QuoteScale > fixedpoint.MaxScale ||
		event.ScaleVersion == 0 {
		return Event{}, fmt.Errorf("%w: scale metadata is invalid", ErrInvalidEvent)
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
		Epoch:         event.Epoch,
		TradeID:       tradeEvent.TradeID,
		Symbol:        symbol,
		Price:         fixedpoint.FormatInt64(int64(tradeEvent.Price), event.PriceScale),
		Qty:           fixedpoint.FormatInt64(int64(tradeEvent.Size), event.QtyScale),
		QuoteQty:      fixedpoint.FormatInt64(int64(tradeEvent.QuoteUnits), event.QuoteScale),
		PriceTicks:    strconv.FormatInt(int64(tradeEvent.Price), 10),
		QtyLots:       strconv.FormatInt(int64(tradeEvent.Size), 10),
		QuoteUnits:    strconv.FormatInt(int64(tradeEvent.QuoteUnits), 10),
		PriceScale:    event.PriceScale,
		QtyScale:      event.QtyScale,
		QuoteScale:    event.QuoteScale,
		ScaleVersion:  event.ScaleVersion,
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
	if e.PriceScale > fixedpoint.MaxScale ||
		e.QtyScale > fixedpoint.MaxScale ||
		e.QuoteScale > fixedpoint.MaxScale ||
		e.ScaleVersion == 0 {
		return fmt.Errorf("%w: scale metadata is invalid", ErrInvalidEvent)
	}
	priceTicks, err := strconv.ParseInt(e.PriceTicks, 10, 64)
	if err != nil || priceTicks <= 0 {
		return fmt.Errorf("%w: price_ticks is invalid", ErrInvalidEvent)
	}
	qtyLots, err := strconv.ParseInt(e.QtyLots, 10, 64)
	if err != nil || qtyLots <= 0 {
		return fmt.Errorf("%w: qty_lots is invalid", ErrInvalidEvent)
	}
	quoteUnits, err := strconv.ParseInt(e.QuoteUnits, 10, 64)
	if err != nil || quoteUnits <= 0 {
		return fmt.Errorf("%w: quote_units is invalid", ErrInvalidEvent)
	}
	if err := validateDecimalScale(e.Price, priceTicks, e.PriceScale); err != nil {
		return fmt.Errorf("%w: price is invalid", ErrInvalidEvent)
	}
	if err := validateDecimalScale(e.Qty, qtyLots, e.QtyScale); err != nil {
		return fmt.Errorf("%w: qty is invalid", ErrInvalidEvent)
	}
	if err := validateDecimalScale(e.QuoteQty, quoteUnits, e.QuoteScale); err != nil {
		return fmt.Errorf("%w: quote_qty is invalid", ErrInvalidEvent)
	}
	expectedQuote, err := fixedpoint.MulDivRound(
		priceTicks,
		qtyLots,
		e.PriceScale,
		e.QtyScale,
		e.QuoteScale,
	)
	if err != nil || expectedQuote != quoteUnits {
		return fmt.Errorf("%w: quote_qty does not match price and qty", ErrInvalidEvent)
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
		PriceTicks:   engine.PriceTicks(mustParseInt64(e.PriceTicks)),
		QtyLots:      engine.QtyLots(mustParseInt64(e.QtyLots)),
		QuoteUnits:   engine.QuoteUnits(mustParseInt64(e.QuoteUnits)),
		PriceScale:   e.PriceScale,
		QtyScale:     e.QtyScale,
		QuoteScale:   e.QuoteScale,
		ScaleVersion: e.ScaleVersion,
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
			UserID:       e.MakerUserID,
			TradeID:      e.TradeID,
			OrderID:      e.MakerOrderID,
			Symbol:       e.Symbol,
			Side:         makerSide,
			Role:         RoleMaker,
			PriceTicks:   engine.PriceTicks(mustParseInt64(e.PriceTicks)),
			QtyLots:      engine.QtyLots(mustParseInt64(e.QtyLots)),
			QuoteUnits:   engine.QuoteUnits(mustParseInt64(e.QuoteUnits)),
			PriceScale:   e.PriceScale,
			QtyScale:     e.QtyScale,
			QuoteScale:   e.QuoteScale,
			ScaleVersion: e.ScaleVersion,
			FeeUnits:     "0",
			FeeAsset:     "",
			CreatedAt:    e.CreatedAt,
		},
		{
			UserID:       e.TakerUserID,
			TradeID:      e.TradeID,
			OrderID:      e.TakerOrderID,
			Symbol:       e.Symbol,
			Side:         takerSide,
			Role:         RoleTaker,
			PriceTicks:   engine.PriceTicks(mustParseInt64(e.PriceTicks)),
			QtyLots:      engine.QtyLots(mustParseInt64(e.QtyLots)),
			QuoteUnits:   engine.QuoteUnits(mustParseInt64(e.QuoteUnits)),
			PriceScale:   e.PriceScale,
			QtyScale:     e.QtyScale,
			QuoteScale:   e.QuoteScale,
			ScaleVersion: e.ScaleVersion,
			FeeUnits:     "0",
			FeeAsset:     "",
			CreatedAt:    e.CreatedAt,
		},
	}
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
	symbol = canonicalSymbolReplacer.Replace(symbol)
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
		if (char < 'A' || char > 'Z') && (char < '0' || char > '9') {
			return fmt.Errorf("%w: symbol=%q", ErrInvalidEvent, symbol)
		}
	}
	return nil
}

func validateDecimalScale(value string, ticks int64, scale uint8) error {
	parsed, err := fixedpoint.ParseInt64(value, scale)
	if err != nil || parsed != ticks {
		return fmt.Errorf("decimal does not match integer value")
	}
	return nil
}

func mustParseInt64(value string) int64 {
	parsed, _ := strconv.ParseInt(value, 10, 64)
	return parsed
}

func validSide(side Side) bool {
	return side == SideBuy || side == SideSell
}
