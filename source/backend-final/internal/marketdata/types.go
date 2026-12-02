package marketdata

const (
	DefaultDepth              = 20
	MaxDepth                  = 100
	DefaultSubscriptionBuffer = 64
	DefaultMaxCandles         = 120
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
	Price    float64 `json:"price"`
	Quantity float64 `json:"quantity"`
}

type Ticker struct {
	LastPrice   float64 `json:"last_price"`
	BestBid     float64 `json:"best_bid"`
	BestAsk     float64 `json:"best_ask"`
	OpenPrice   float64 `json:"open_price"`
	HighPrice   float64 `json:"high_price"`
	LowPrice    float64 `json:"low_price"`
	BaseVolume  float64 `json:"base_volume"`
	QuoteVolume float64 `json:"quote_volume"`
	UpdatedAt   int64   `json:"updated_at_unix_millis"`
}

type Candle struct {
	Start       int64   `json:"start_unix_millis"`
	Open        float64 `json:"open"`
	High        float64 `json:"high"`
	Low         float64 `json:"low"`
	Close       float64 `json:"close"`
	BaseVolume  float64 `json:"base_volume"`
	QuoteVolume float64 `json:"quote_volume"`
}

type Snapshot struct {
	Market    string   `json:"market"`
	Sequence  uint64   `json:"sequence"`
	Timestamp int64    `json:"timestamp_unix_millis"`
	Ticker    Ticker   `json:"ticker"`
	Bids      []Level  `json:"bids"`
	Asks      []Level  `json:"asks"`
	Candles   []Candle `json:"candles"`
}

type DepthDelta struct {
	Side     Side    `json:"side"`
	Price    float64 `json:"price"`
	Quantity float64 `json:"quantity"`
}

type Trade struct {
	TradeID       uint64  `json:"trade_id"`
	Price         float64 `json:"price"`
	Quantity      float64 `json:"quantity"`
	AggressorSide Side    `json:"aggressor_side"`
	Timestamp     int64   `json:"timestamp_unix_millis"`
}

// Message is immutable after publication. Snapshot is sent only as the initial
// full image; delta messages carry a ticker and optional depth/trade changes.
type Message struct {
	Type      MessageType  `json:"type"`
	Market    string       `json:"market"`
	Sequence  uint64       `json:"sequence"`
	Timestamp int64        `json:"timestamp_unix_millis"`
	Snapshot  *Snapshot    `json:"snapshot,omitempty"`
	Ticker    *Ticker      `json:"ticker,omitempty"`
	Depth     []DepthDelta `json:"depth,omitempty"`
	Trade     *Trade       `json:"trade,omitempty"`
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
