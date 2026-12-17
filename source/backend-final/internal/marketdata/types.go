package marketdata

import "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"

const (
	DefaultDepth              = 20
	MaxDepth                  = 100
	DefaultSubscriptionBuffer = 64
	DefaultMaxCandles         = 120
	SnapshotVersion           = 2
)

type MessageType string

const (
	MessageTypeSnapshot MessageType = "snapshot"
	MessageTypeDelta    MessageType = "delta"
)

type Side string

const (
	SideBid  Side = "bid"
	SideAsk  Side = "ask"
	SideBuy  Side = "buy"
	SideSell Side = "sell"
)

type Level struct {
	Price    engine.PriceTicks `json:"price"`
	Quantity engine.QtyLots    `json:"quantity"`
}

type Ticker struct {
	LastPrice   engine.PriceTicks `json:"last_price"`
	BestBid     engine.PriceTicks `json:"best_bid"`
	BestAsk     engine.PriceTicks `json:"best_ask"`
	OpenPrice   engine.PriceTicks `json:"open_price"`
	HighPrice   engine.PriceTicks `json:"high_price"`
	LowPrice    engine.PriceTicks `json:"low_price"`
	BaseVolume  engine.QtyLots    `json:"base_volume"`
	QuoteVolume engine.QuoteUnits `json:"quote_volume"`
	UpdatedAt   int64             `json:"updated_at_unix_millis"`
}

type Candle struct {
	Start       int64             `json:"start_unix_millis"`
	Open        engine.PriceTicks `json:"open"`
	High        engine.PriceTicks `json:"high"`
	Low         engine.PriceTicks `json:"low"`
	Close       engine.PriceTicks `json:"close"`
	BaseVolume  engine.QtyLots    `json:"base_volume"`
	QuoteVolume engine.QuoteUnits `json:"quote_volume"`
}

type Snapshot struct {
	Version      int    `json:"version"`
	Market       string `json:"market"`
	PriceScale   uint8  `json:"price_scale"`
	QtyScale     uint8  `json:"qty_scale"`
	QuoteScale   uint8  `json:"quote_scale"`
	ScaleVersion uint32 `json:"scale_version"`
	Sequence     uint64 `json:"sequence"`
	Timestamp    int64  `json:"timestamp_unix_millis"`
	Ticker       Ticker `json:"ticker"`
	Bids         []Level
	Asks         []Level
	Candles      []Candle `json:"candles"`
}

type DepthDelta struct {
	Side     Side              `json:"side"`
	Price    engine.PriceTicks `json:"price"`
	Quantity engine.QtyLots    `json:"quantity"`
}

type Trade struct {
	TradeID       uint64            `json:"trade_id"`
	Price         engine.PriceTicks `json:"price"`
	Quantity      engine.QtyLots    `json:"quantity"`
	QuoteUnits    engine.QuoteUnits `json:"quote_units"`
	AggressorSide Side              `json:"aggressor_side"`
	Timestamp     int64             `json:"timestamp_unix_millis"`
}

// Message is immutable after publication. Snapshot is sent only as the initial
// full image; delta messages carry a ticker and optional depth/trade changes.
type Message struct {
	Type         MessageType  `json:"type"`
	Market       string       `json:"market"`
	Sequence     uint64       `json:"sequence"`
	PrevSequence uint64       `json:"prev_sequence,omitempty"`
	Timestamp    int64        `json:"timestamp_unix_millis"`
	PriceScale   uint8        `json:"price_scale"`
	QtyScale     uint8        `json:"qty_scale"`
	QuoteScale   uint8        `json:"quote_scale"`
	ScaleVersion uint32       `json:"scale_version"`
	Snapshot     *Snapshot    `json:"snapshot,omitempty"`
	Ticker       *Ticker      `json:"ticker,omitempty"`
	Depth        []DepthDelta `json:"depth,omitempty"`
	Trade        *Trade       `json:"trade,omitempty"`
}

func normalizeDepth(depth, fallback, maximum int) int {
	if depth <= 0 {
		depth = fallback
	}
	if depth <= 0 {
		depth = DefaultDepth
	}
	if maximum <= 0 {
		maximum = MaxDepth
	}
	if depth > maximum {
		return maximum
	}
	return depth
}
