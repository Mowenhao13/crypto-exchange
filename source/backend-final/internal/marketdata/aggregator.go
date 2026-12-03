package marketdata

import (
	"errors"
	"fmt"
	"math"
	"sort"
	"sync"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
)

var ErrUnknownMarket = errors.New("marketdata: unknown market")

type Options struct {
	DefaultDepth       int
	MaxDepth           int
	MaxCandles         int
	SubscriptionBuffer int
	Now                func() time.Time
}

func (o Options) normalized() Options {
	if o.DefaultDepth <= 0 {
		o.DefaultDepth = DefaultDepth
	}
	if o.MaxDepth <= 0 {
		o.MaxDepth = MaxDepth
	}
	if o.DefaultDepth > o.MaxDepth {
		o.DefaultDepth = o.MaxDepth
	}
	if o.MaxCandles <= 0 {
		o.MaxCandles = DefaultMaxCandles
	}
	if o.SubscriptionBuffer <= 0 {
		o.SubscriptionBuffer = DefaultSubscriptionBuffer
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	return o
}

type Aggregator struct {
	mu      sync.RWMutex
	markets map[string]*marketState
	hub     *hub
	options Options
}

type marketState struct {
	market    string
	sequence  uint64
	timestamp int64

	orders  map[engine.OrderID]restingOrder
	bids    map[float64]float64
	asks    map[float64]float64
	bestBid float64
	bestAsk float64

	ticker       Ticker
	candles      map[int64]*Candle
	candleStarts []int64
}

type restingOrder struct {
	side     Side
	price    float64
	quantity float64
}

func NewAggregator(options Options) *Aggregator {
	return &Aggregator{
		markets: make(map[string]*marketState),
		hub:     newHub(),
		options: options.normalized(),
	}
}

// Seed initializes a market from recovered orderbook state so snapshots are
// available before the next live matching event arrives.
func (a *Aggregator) Seed(market string, book *engine.Orderbook) error {
	if market == "" {
		return fmt.Errorf("marketdata: market must not be empty")
	}
	if book == nil {
		return fmt.Errorf("marketdata: orderbook must not be nil")
	}

	state := &marketState{
		market:    market,
		timestamp: a.options.Now().UnixMilli(),
		orders:    make(map[engine.OrderID]restingOrder),
		bids:      make(map[float64]float64),
		asks:      make(map[float64]float64),
		candles:   make(map[int64]*Candle),
	}
	bookSnapshot := book.Snapshot()
	for _, level := range bookSnapshot.Bids {
		state.bids[level.Price] = level.TotalVolume
		for _, order := range level.Orders {
			state.orders[order.ID] = restingOrder{
				side:     SideBid,
				price:    level.Price,
				quantity: order.Size,
			}
		}
	}
	state.bestBid = bestPrice(state.bids, true)
	for _, level := range bookSnapshot.Asks {
		state.asks[level.Price] = level.TotalVolume
		for _, order := range level.Orders {
			state.orders[order.ID] = restingOrder{
				side:     SideAsk,
				price:    level.Price,
				quantity: order.Size,
			}
		}
	}
	state.bestAsk = bestPrice(state.asks, false)
	for _, trade := range book.TradesSnapshot() {
		state.applyTradeLocked(trade, a.options.Now, a.options.MaxCandles)
	}

	a.mu.Lock()
	a.markets[market] = state
	a.mu.Unlock()
	return nil
}

// Apply consumes one immutable matching event and broadcasts the resulting
// market-data delta. It rejects stale events by comparing the per-market
// sequence before mutating state.
func (a *Aggregator) Apply(event engine.Event) (bool, error) {
	if event.Market == "" {
		return false, fmt.Errorf("marketdata: event market must not be empty")
	}
	if event.Kind != engine.EventKindOrderState && event.Kind != engine.EventKindTrade {
		return false, fmt.Errorf("marketdata: unsupported event kind %s", event.Kind)
	}

	a.mu.Lock()
	state := a.ensureMarketLocked(event.Market)
	if event.Sequence != 0 && event.Sequence <= state.sequence {
		a.mu.Unlock()
		return false, nil
	}

	timestamp := eventTimestamp(event, a.options.Now)
	if timestamp > 0 {
		state.timestamp = timestamp
	}
	if event.Sequence != 0 {
		state.sequence = event.Sequence
	}

	var (
		depthDeltas []DepthDelta
		trade       *Trade
	)
	switch event.Kind {
	case engine.EventKindOrderState:
		depthDeltas = state.applyOrderLocked(event.Order.Order)
	case engine.EventKindTrade:
		state.applyTradeLocked(event.Trade, a.options.Now, a.options.MaxCandles)
		trade = publicTrade(event.Trade, timestamp)
	}

	ticker := state.currentTickerLocked()
	message := Message{
		Type:      MessageTypeDelta,
		Market:    state.market,
		Sequence:  state.sequence,
		Timestamp: state.timestamp,
		Ticker:    &ticker,
		Depth:     depthDeltas,
		Trade:     trade,
	}
	market := state.market
	a.mu.Unlock()

	a.hub.publish(market, message)
	return true, nil
}

func (a *Aggregator) Snapshot(market string, depth int) (Snapshot, bool) {
	a.mu.RLock()
	defer a.mu.RUnlock()

	state, ok := a.markets[market]
	if !ok {
		return Snapshot{}, false
	}
	depth = normalizeDepth(depth, a.options.DefaultDepth, a.options.MaxDepth)
	return state.snapshotLocked(depth), true
}

// SnapshotAndSubscribe registers the subscriber before reading the snapshot.
// This ordering prevents a gap between the initial image and live deltas.
func (a *Aggregator) SnapshotAndSubscribe(
	market string,
	depth int,
	buffer int,
) (Snapshot, *Subscription, bool) {
	a.mu.RLock()
	defer a.mu.RUnlock()

	state, ok := a.markets[market]
	if !ok {
		return Snapshot{}, nil, false
	}
	depth = normalizeDepth(depth, a.options.DefaultDepth, a.options.MaxDepth)
	if buffer <= 0 {
		buffer = a.options.SubscriptionBuffer
	}
	subscription := a.hub.subscribe(market, buffer)
	return state.snapshotLocked(depth), subscription, true
}

func (a *Aggregator) Subscribe(market string, buffer int) (*Subscription, bool) {
	a.mu.RLock()
	defer a.mu.RUnlock()

	if _, ok := a.markets[market]; !ok {
		return nil, false
	}
	if buffer <= 0 {
		buffer = a.options.SubscriptionBuffer
	}
	return a.hub.subscribe(market, buffer), true
}

func (a *Aggregator) DefaultDepth() int {
	return a.options.DefaultDepth
}

func (a *Aggregator) MaxDepth() int {
	return a.options.MaxDepth
}

func (a *Aggregator) ensureMarketLocked(market string) *marketState {
	state, ok := a.markets[market]
	if ok {
		return state
	}
	state = &marketState{
		market:    market,
		timestamp: a.options.Now().UnixMilli(),
		orders:    make(map[engine.OrderID]restingOrder),
		bids:      make(map[float64]float64),
		asks:      make(map[float64]float64),
		candles:   make(map[int64]*Candle),
	}
	a.markets[market] = state
	return state
}

func (s *marketState) applyOrderLocked(order engine.OrderSnapshot) []DepthDelta {
	if order.ID == 0 {
		return nil
	}

	oldOrder, existed := s.orders[order.ID]
	newSide := SideAsk
	if order.Bid {
		newSide = SideBid
	}
	newResting := order.Price > 0 &&
		order.Size > 0 &&
		(order.Status == engine.OrderStatusOpen || order.Status == engine.OrderStatusPartiallyFilled)

	if existed && newResting && oldOrder.side == newSide && oldOrder.price == order.Price {
		s.orders[order.ID] = restingOrder{
			side:     newSide,
			price:    order.Price,
			quantity: order.Size,
		}
		if almostEqual(oldOrder.quantity, order.Size) {
			return nil
		}
		s.adjustLevelLocked(newSide, order.Price, order.Size-oldOrder.quantity)
		return []DepthDelta{{
			Side:     newSide,
			Price:    order.Price,
			Quantity: order.Size,
		}}
	}

	if existed {
		s.adjustLevelLocked(oldOrder.side, oldOrder.price, -oldOrder.quantity)
		delete(s.orders, order.ID)
	}
	if newResting {
		s.orders[order.ID] = restingOrder{
			side:     newSide,
			price:    order.Price,
			quantity: order.Size,
		}
		s.adjustLevelLocked(newSide, order.Price, order.Size)
	}

	var deltas []DepthDelta
	if existed {
		deltas = append(deltas, DepthDelta{
			Side:     oldOrder.side,
			Price:    oldOrder.price,
			Quantity: s.levelQuantityLocked(oldOrder.side, oldOrder.price),
		})
	}
	if newResting && (!existed || oldOrder.side != newSide || oldOrder.price != order.Price) {
		deltas = append(deltas, DepthDelta{
			Side:     newSide,
			Price:    order.Price,
			Quantity: s.levelQuantityLocked(newSide, order.Price),
		})
	}
	return deltas
}

func (s *marketState) adjustLevelLocked(side Side, price, delta float64) {
	levels := s.bids
	if side == SideAsk {
		levels = s.asks
	}
	quantity := levels[price] + delta
	if quantity <= 1e-12 {
		delete(levels, price)
		if side == SideBid && price == s.bestBid {
			s.bestBid = bestPrice(s.bids, true)
		}
		if side == SideAsk && price == s.bestAsk {
			s.bestAsk = bestPrice(s.asks, false)
		}
		return
	}
	levels[price] = quantity
	if side == SideBid && (s.bestBid == 0 || price > s.bestBid) {
		s.bestBid = price
	}
	if side == SideAsk && (s.bestAsk == 0 || price < s.bestAsk) {
		s.bestAsk = price
	}
}

func (s *marketState) levelQuantityLocked(side Side, price float64) float64 {
	if side == SideBid {
		return s.bids[price]
	}
	return s.asks[price]
}

func (s *marketState) applyTradeLocked(trade engine.TradeEvent, now func() time.Time, maxCandles int) {
	if trade.Price <= 0 || trade.Size <= 0 {
		return
	}
	timestamp := trade.Timestamp
	if timestamp <= 0 {
		timestamp = now().UnixMilli()
	}
	if s.ticker.OpenPrice == 0 {
		s.ticker.OpenPrice = trade.Price
	}
	s.ticker.LastPrice = trade.Price
	if s.ticker.HighPrice == 0 || trade.Price > s.ticker.HighPrice {
		s.ticker.HighPrice = trade.Price
	}
	if s.ticker.LowPrice == 0 || trade.Price < s.ticker.LowPrice {
		s.ticker.LowPrice = trade.Price
	}
	s.ticker.BaseVolume += trade.Size
	s.ticker.QuoteVolume += trade.Price * trade.Size
	s.ticker.UpdatedAt = timestamp
	if timestamp > s.timestamp {
		s.timestamp = timestamp
	}

	start := timestamp - timestamp%int64(time.Minute/time.Millisecond)
	candle := s.candles[start]
	if candle == nil {
		candle = &Candle{
			Start: start,
			Open:  trade.Price,
			High:  trade.Price,
			Low:   trade.Price,
		}
		s.candles[start] = candle
		s.insertCandleStartLocked(start)
	}
	if trade.Price > candle.High {
		candle.High = trade.Price
	}
	if trade.Price < candle.Low {
		candle.Low = trade.Price
	}
	candle.Close = trade.Price
	candle.BaseVolume += trade.Size
	candle.QuoteVolume += trade.Price * trade.Size
	s.trimCandlesLocked(maxCandles)
}

func (s *marketState) insertCandleStartLocked(start int64) {
	index := sort.Search(len(s.candleStarts), func(i int) bool {
		return s.candleStarts[i] >= start
	})
	s.candleStarts = append(s.candleStarts, 0)
	copy(s.candleStarts[index+1:], s.candleStarts[index:])
	s.candleStarts[index] = start
}

func (s *marketState) trimCandlesLocked(maxCandles int) {
	for len(s.candles) > maxCandles {
		oldest := s.candleStarts[0]
		delete(s.candles, oldest)
		s.candleStarts = s.candleStarts[1:]
	}
}

func (s *marketState) currentTickerLocked() Ticker {
	ticker := s.ticker
	ticker.BestBid = s.bestBid
	ticker.BestAsk = s.bestAsk
	ticker.UpdatedAt = s.timestamp
	return ticker
}

func (s *marketState) snapshotLocked(depth int) Snapshot {
	candles := make([]Candle, 0, len(s.candles))
	for _, start := range s.candleStarts {
		if candle := s.candles[start]; candle != nil {
			candles = append(candles, *candle)
		}
	}

	return Snapshot{
		Market:    s.market,
		Sequence:  s.sequence,
		Timestamp: s.timestamp,
		Ticker:    s.currentTickerLocked(),
		Bids:      sortedLevels(s.bids, true, depth),
		Asks:      sortedLevels(s.asks, false, depth),
		Candles:   candles,
	}
}

func sortedLevels(levels map[float64]float64, descending bool, limit int) []Level {
	result := make([]Level, 0, len(levels))
	for price, quantity := range levels {
		result = append(result, Level{Price: price, Quantity: quantity})
	}
	sort.Slice(result, func(i, j int) bool {
		if descending {
			return result[i].Price > result[j].Price
		}
		return result[i].Price < result[j].Price
	})
	if len(result) > limit {
		result = result[:limit]
	}
	return result
}

func bestPrice(levels map[float64]float64, bid bool) float64 {
	var (
		best  float64
		found bool
	)
	for price := range levels {
		if !found || (bid && price > best) || (!bid && price < best) {
			best = price
			found = true
		}
	}
	return best
}

func publicTrade(trade engine.TradeEvent, timestamp int64) *Trade {
	side := SideSell
	if trade.AggressorBid {
		side = SideBuy
	}
	return &Trade{
		TradeID:       trade.TradeID,
		Price:         trade.Price,
		Quantity:      trade.Size,
		AggressorSide: side,
		Timestamp:     timestamp,
	}
}

func eventTimestamp(event engine.Event, now func() time.Time) int64 {
	switch event.Kind {
	case engine.EventKindOrderState:
		if event.Order.Timestamp > 0 {
			return event.Order.Timestamp
		}
	case engine.EventKindTrade:
		if event.Trade.Timestamp > 0 {
			return event.Trade.Timestamp
		}
	}
	return now().UnixMilli()
}

func almostEqual(left, right float64) bool {
	scale := math.Max(1, math.Max(math.Abs(left), math.Abs(right)))
	return math.Abs(left-right) <= scale*1e-12
}
