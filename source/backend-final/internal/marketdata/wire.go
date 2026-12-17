package marketdata

import (
	"strconv"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/fixedpoint"
)

type WireLevel struct {
	Price      string `json:"price"`
	PriceTicks string `json:"price_ticks"`
	Quantity   string `json:"quantity"`
	QtyLots    string `json:"qty_lots"`
}

type WireTicker struct {
	LastPrice      string `json:"last_price"`
	BestBid        string `json:"best_bid"`
	BestAsk        string `json:"best_ask"`
	OpenPrice      string `json:"open_price"`
	HighPrice      string `json:"high_price"`
	LowPrice       string `json:"low_price"`
	BaseVolume     string `json:"base_volume"`
	QuoteVolume    string `json:"quote_volume"`
	LastPriceTicks string `json:"last_price_ticks"`
	BestBidTicks   string `json:"best_bid_ticks"`
	BestAskTicks   string `json:"best_ask_ticks"`
	OpenPriceTicks string `json:"open_price_ticks"`
	HighPriceTicks string `json:"high_price_ticks"`
	LowPriceTicks  string `json:"low_price_ticks"`
	BaseVolumeLots string `json:"base_volume_lots"`
	QuoteUnits     string `json:"quote_units"`
	UpdatedAt      int64  `json:"updated_at_unix_millis"`
}

type WireCandle struct {
	Start          int64  `json:"start_unix_millis"`
	Open           string `json:"open"`
	High           string `json:"high"`
	Low            string `json:"low"`
	Close          string `json:"close"`
	BaseVolume     string `json:"base_volume"`
	QuoteVolume    string `json:"quote_volume"`
	OpenTicks      string `json:"open_ticks"`
	HighTicks      string `json:"high_ticks"`
	LowTicks       string `json:"low_ticks"`
	CloseTicks     string `json:"close_ticks"`
	BaseVolumeLots string `json:"base_volume_lots"`
	QuoteUnits     string `json:"quote_units"`
}

type WireSnapshot struct {
	Version      int          `json:"version"`
	Market       string       `json:"market"`
	PriceScale   uint8        `json:"price_scale"`
	QtyScale     uint8        `json:"qty_scale"`
	QuoteScale   uint8        `json:"quote_scale"`
	ScaleVersion uint32       `json:"scale_version"`
	Sequence     uint64       `json:"sequence"`
	LastUpdateID uint64       `json:"last_update_id"`
	Timestamp    int64        `json:"timestamp_unix_millis"`
	Ticker       WireTicker   `json:"ticker"`
	Bids         []WireLevel  `json:"bids"`
	Asks         []WireLevel  `json:"asks"`
	Candles      []WireCandle `json:"candles"`
}

type WireDepthDelta struct {
	Side       Side   `json:"side"`
	Price      string `json:"price"`
	PriceTicks string `json:"price_ticks"`
	Quantity   string `json:"quantity"`
	QtyLots    string `json:"qty_lots"`
}

type WireTrade struct {
	TradeID       uint64 `json:"trade_id"`
	Price         string `json:"price"`
	Quantity      string `json:"quantity"`
	QuoteQuantity string `json:"quote_quantity"`
	PriceTicks    string `json:"price_ticks"`
	QtyLots       string `json:"qty_lots"`
	QuoteUnits    string `json:"quote_units"`
	AggressorSide Side   `json:"aggressor_side"`
	Timestamp     int64  `json:"timestamp_unix_millis"`
}

type WireMessage struct {
	Type          MessageType      `json:"type"`
	Market        string           `json:"market"`
	Sequence      uint64           `json:"sequence"`
	FirstUpdateID uint64           `json:"first_update_id,omitempty"`
	FinalUpdateID uint64           `json:"final_update_id,omitempty"`
	PrevFinalID   uint64           `json:"prev_final_id,omitempty"`
	Timestamp     int64            `json:"timestamp_unix_millis"`
	PriceScale    uint8            `json:"price_scale"`
	QtyScale      uint8            `json:"qty_scale"`
	QuoteScale    uint8            `json:"quote_scale"`
	ScaleVersion  uint32           `json:"scale_version"`
	Snapshot      *WireSnapshot    `json:"snapshot,omitempty"`
	Ticker        *WireTicker      `json:"ticker,omitempty"`
	Depth         []WireDepthDelta `json:"depth,omitempty"`
	Trade         *WireTrade       `json:"trade,omitempty"`
}

func (s Snapshot) Wire() WireSnapshot {
	return WireSnapshot{
		Version:      s.Version,
		Market:       s.Market,
		PriceScale:   s.PriceScale,
		QtyScale:     s.QtyScale,
		QuoteScale:   s.QuoteScale,
		ScaleVersion: s.ScaleVersion,
		Sequence:     s.Sequence,
		LastUpdateID: s.Sequence,
		Timestamp:    s.Timestamp,
		Ticker:       wireTicker(s.Ticker, s.PriceScale, s.QtyScale, s.QuoteScale),
		Bids:         wireLevels(s.Bids, s.PriceScale, s.QtyScale),
		Asks:         wireLevels(s.Asks, s.PriceScale, s.QtyScale),
		Candles:      wireCandles(s.Candles, s.PriceScale, s.QtyScale, s.QuoteScale),
	}
}

func (m Message) Wire() WireMessage {
	wire := WireMessage{
		Type:         m.Type,
		Market:       m.Market,
		Sequence:     m.Sequence,
		Timestamp:    m.Timestamp,
		PriceScale:   m.PriceScale,
		QtyScale:     m.QtyScale,
		QuoteScale:   m.QuoteScale,
		ScaleVersion: m.ScaleVersion,
	}
	if m.Type == MessageTypeDelta {
		wire.FirstUpdateID = m.Sequence
		wire.FinalUpdateID = m.Sequence
		wire.PrevFinalID = m.PrevSequence
	}
	if m.Snapshot != nil {
		snapshot := m.Snapshot.Wire()
		wire.Snapshot = &snapshot
	}
	if m.Ticker != nil {
		ticker := wireTicker(*m.Ticker, m.PriceScale, m.QtyScale, m.QuoteScale)
		wire.Ticker = &ticker
	}
	if len(m.Depth) > 0 {
		wire.Depth = make([]WireDepthDelta, len(m.Depth))
		for i, delta := range m.Depth {
			wire.Depth[i] = WireDepthDelta{
				Side:       delta.Side,
				Price:      formatPrice(delta.Price, m.PriceScale),
				PriceTicks: formatInteger(int64(delta.Price)),
				Quantity:   formatQty(delta.Quantity, m.QtyScale),
				QtyLots:    formatInteger(int64(delta.Quantity)),
			}
		}
	}
	if m.Trade != nil {
		trade := WireTrade{
			TradeID:       m.Trade.TradeID,
			Price:         formatPrice(m.Trade.Price, m.PriceScale),
			Quantity:      formatQty(m.Trade.Quantity, m.QtyScale),
			QuoteQuantity: formatQuote(m.Trade.QuoteUnits, m.QuoteScale),
			PriceTicks:    formatInteger(int64(m.Trade.Price)),
			QtyLots:       formatInteger(int64(m.Trade.Quantity)),
			QuoteUnits:    formatInteger(int64(m.Trade.QuoteUnits)),
			AggressorSide: m.Trade.AggressorSide,
			Timestamp:     m.Trade.Timestamp,
		}
		wire.Trade = &trade
	}
	return wire
}

func wireTicker(ticker Ticker, priceScale, qtyScale, quoteScale uint8) WireTicker {
	return WireTicker{
		LastPrice:      formatPrice(ticker.LastPrice, priceScale),
		BestBid:        formatPrice(ticker.BestBid, priceScale),
		BestAsk:        formatPrice(ticker.BestAsk, priceScale),
		OpenPrice:      formatPrice(ticker.OpenPrice, priceScale),
		HighPrice:      formatPrice(ticker.HighPrice, priceScale),
		LowPrice:       formatPrice(ticker.LowPrice, priceScale),
		BaseVolume:     formatQty(ticker.BaseVolume, qtyScale),
		QuoteVolume:    formatQuote(ticker.QuoteVolume, quoteScale),
		LastPriceTicks: formatInteger(int64(ticker.LastPrice)),
		BestBidTicks:   formatInteger(int64(ticker.BestBid)),
		BestAskTicks:   formatInteger(int64(ticker.BestAsk)),
		OpenPriceTicks: formatInteger(int64(ticker.OpenPrice)),
		HighPriceTicks: formatInteger(int64(ticker.HighPrice)),
		LowPriceTicks:  formatInteger(int64(ticker.LowPrice)),
		BaseVolumeLots: formatInteger(int64(ticker.BaseVolume)),
		QuoteUnits:     formatInteger(int64(ticker.QuoteVolume)),
		UpdatedAt:      ticker.UpdatedAt,
	}
}

func wireLevels(levels []Level, priceScale, qtyScale uint8) []WireLevel {
	result := make([]WireLevel, len(levels))
	for i, level := range levels {
		result[i] = WireLevel{
			Price:      formatPrice(level.Price, priceScale),
			PriceTicks: formatInteger(int64(level.Price)),
			Quantity:   formatQty(level.Quantity, qtyScale),
			QtyLots:    formatInteger(int64(level.Quantity)),
		}
	}
	return result
}

func wireCandles(candles []Candle, priceScale, qtyScale, quoteScale uint8) []WireCandle {
	result := make([]WireCandle, len(candles))
	for i, candle := range candles {
		result[i] = WireCandle{
			Start:          candle.Start,
			Open:           formatPrice(candle.Open, priceScale),
			High:           formatPrice(candle.High, priceScale),
			Low:            formatPrice(candle.Low, priceScale),
			Close:          formatPrice(candle.Close, priceScale),
			BaseVolume:     formatQty(candle.BaseVolume, qtyScale),
			QuoteVolume:    formatQuote(candle.QuoteVolume, quoteScale),
			OpenTicks:      formatInteger(int64(candle.Open)),
			HighTicks:      formatInteger(int64(candle.High)),
			LowTicks:       formatInteger(int64(candle.Low)),
			CloseTicks:     formatInteger(int64(candle.Close)),
			BaseVolumeLots: formatInteger(int64(candle.BaseVolume)),
			QuoteUnits:     formatInteger(int64(candle.QuoteVolume)),
		}
	}
	return result
}

func formatPrice(value engine.PriceTicks, scale uint8) string {
	return fixedpoint.FormatInt64(int64(value), scale)
}

func formatQty(value engine.QtyLots, scale uint8) string {
	return fixedpoint.FormatInt64(int64(value), scale)
}

func formatQuote(value engine.QuoteUnits, scale uint8) string {
	return fixedpoint.FormatInt64(int64(value), scale)
}

func formatInteger(value int64) string {
	return strconv.FormatInt(value, 10)
}
