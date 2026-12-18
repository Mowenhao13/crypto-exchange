package marketdata

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bytedance/sonic"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/fixedpoint"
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
	markets sync.Map
	hub     *hub
	options Options
}

type marketAggregator struct {
	mu        sync.RWMutex
	state     marketState
	version   atomic.Uint64
	publishMu sync.Mutex
	published atomic.Pointer[PublishedSnapshot]
}

// PublishedSnapshot is an immutable, zero-copy REST read image. It is built
// lazily on demand and cached atomically until the market state advances.
type PublishedSnapshot struct {
	Depth        int
	LastUpdateID uint64
	Wire         WireSnapshot
	JSON         []byte
	stateVersion uint64
}

type marketState struct {
	market            string
	sequence          uint64
	publishedSequence uint64
	timestamp         int64

	orders  map[engine.OrderID]restingOrder
	bids    *priceBook
	asks    *priceBook
	bestBid engine.PriceTicks
	bestAsk engine.PriceTicks
	rules   engine.MarketRules

	ticker       Ticker
	candles      map[int64]*Candle
	candleStarts []int64
}

type restingOrder struct {
	side     Side
	price    engine.PriceTicks
	quantity engine.QtyLots
}

func NewAggregator(options Options) *Aggregator {
	return &Aggregator{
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

	state := newMarketState(market, a.options.Now().UnixMilli())
	state.rules = book.MarketRules()
	bookSnapshot := book.Snapshot()
	for _, level := range bookSnapshot.Bids {
		state.bids.set(level.Price, level.TotalVolume)
		for _, order := range level.Orders {
			state.orders[order.ID] = restingOrder{
				side:     SideBid,
				price:    level.Price,
				quantity: order.Size,
			}
		}
	}
	state.bestBid = state.bids.bestPrice()
	for _, level := range bookSnapshot.Asks {
		state.asks.set(level.Price, level.TotalVolume)
		for _, order := range level.Orders {
			state.orders[order.ID] = restingOrder{
				side:     SideAsk,
				price:    level.Price,
				quantity: order.Size,
			}
		}
	}
	state.bestAsk = state.asks.bestPrice()
	for _, trade := range book.TradesSnapshot() {
		if err := state.applyTradeLocked(trade, a.options.Now, a.options.MaxCandles); err != nil {
			return err
		}
	}

	ma := &marketAggregator{state: *state}
	ma.version.Store(1)
	a.markets.Store(market, ma)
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

	marketState := a.ensureMarket(event.Market)
	marketState.mu.Lock()
	state := &marketState.state
	if event.Sequence != 0 && event.Sequence <= state.sequence {
		marketState.mu.Unlock()
		return false, nil
	}

	timestamp := eventTimestamp(event, a.options.Now)
	if timestamp > 0 {
		state.timestamp = timestamp
	}
	if event.Sequence != 0 {
		state.publishedSequence = state.sequence
		state.sequence = event.Sequence
	}
	if event.ScaleVersion != 0 {
		state.rules = engine.MarketRules{
			PriceScale:   event.PriceScale,
			QtyScale:     event.QtyScale,
			QuoteScale:   event.QuoteScale,
			PriceTick:    1,
			BaseLotSize:  1,
			QuoteStep:    1,
			ScaleVersion: event.ScaleVersion,
		}
	}
	emit := a.hub.hasSubscribers(event.Market)

	var (
		depthDeltas []DepthDelta
		trade       *Trade
	)
	switch event.Kind {
	case engine.EventKindOrderState:
		depthDeltas = state.applyOrderLocked(event.Order.Order, emit)
	case engine.EventKindTrade:
		if err := state.applyTradeLocked(event.Trade, a.options.Now, a.options.MaxCandles); err != nil {
			marketState.mu.Unlock()
			return false, err
		}
		if emit {
			trade = publicTrade(event.Trade, timestamp)
		}
	}
	marketState.version.Add(1)
	if !emit {
		marketState.mu.Unlock()
		return true, nil
	}

	ticker := state.currentTickerLocked()
	message := Message{
		Type:         MessageTypeDelta,
		Market:       state.market,
		Sequence:     state.sequence,
		PrevSequence: state.publishedSequence,
		Timestamp:    state.timestamp,
		PriceScale:   state.rules.PriceScale,
		QtyScale:     state.rules.QtyScale,
		QuoteScale:   state.rules.QuoteScale,
		ScaleVersion: state.rules.ScaleVersion,
		Ticker:       &ticker,
		Depth:        depthDeltas,
		Trade:        trade,
	}
	market := state.market
	marketState.mu.Unlock()

	a.hub.publish(market, message)
	return true, nil
}

func (a *Aggregator) Snapshot(market string, depth int) (Snapshot, bool) {
	marketState, ok := a.market(market)
	if !ok {
		return Snapshot{}, false
	}
	depth = normalizeDepth(depth, a.options.DefaultDepth, a.options.MaxDepth)
	marketState.mu.RLock()
	defer marketState.mu.RUnlock()
	return marketState.state.snapshotLocked(depth), true
}

// PublishedSnapshot returns an immutable, pre-serialized image for the default
// depth. The returned bytes must be treated as read-only. Snapshots are built
// lazily on read and cached atomically so the write path stays zero-allocation.
func (a *Aggregator) PublishedSnapshot(market string) (*PublishedSnapshot, bool) {
	marketState, ok := a.market(market)
	if !ok {
		return nil, false
	}
	ver := marketState.version.Load()
	if published := marketState.published.Load(); published != nil && published.stateVersion == ver {
		return published, true
	}

	marketState.publishMu.Lock()
	defer marketState.publishMu.Unlock()

	ver = marketState.version.Load()
	if published := marketState.published.Load(); published != nil && published.stateVersion == ver {
		return published, true
	}

	depth := a.options.DefaultDepth
	marketState.mu.RLock()
	ver = marketState.version.Load()
	snapshot := marketState.state.snapshotLocked(depth)
	marketState.mu.RUnlock()

	wire := snapshot.Wire()
	encoded, err := sonic.Marshal(wire)
	if err != nil {
		if existing := marketState.published.Load(); existing != nil {
			return existing, true
		}
		return nil, false
	}
	published := &PublishedSnapshot{
		Depth:        depth,
		LastUpdateID: snapshot.Sequence,
		Wire:         wire,
		JSON:         encoded,
		stateVersion: ver,
	}
	marketState.published.Store(published)
	return published, true
}

func (a *Aggregator) SnapshotAndSubscribe(
	market string,
	depth int,
	buffer int,
) (Snapshot, *Subscription, bool) {
	marketState, ok := a.market(market)
	if !ok {
		return Snapshot{}, nil, false
	}
	marketState.mu.RLock()
	defer marketState.mu.RUnlock()

	depth = normalizeDepth(depth, a.options.DefaultDepth, a.options.MaxDepth)
	if buffer <= 0 {
		buffer = a.options.SubscriptionBuffer
	}
	subscription := a.hub.subscribe(market, buffer)
	return marketState.state.snapshotLocked(depth), subscription, true
}

func (a *Aggregator) Subscribe(market string, buffer int) (*Subscription, bool) {
	if _, ok := a.market(market); !ok {
		return nil, false
	}
	if buffer <= 0 {
		buffer = a.options.SubscriptionBuffer
	}
	return a.hub.subscribe(market, buffer), true
}

// Markets returns a detached list of market names currently projected.
func (a *Aggregator) Markets() []string {
	var names []string
	a.markets.Range(func(key, _ any) bool {
		if name, ok := key.(string); ok {
			names = append(names, name)
		}
		return true
	})
	sort.Strings(names)
	return names
}

func (a *Aggregator) DefaultDepth() int {
	return a.options.DefaultDepth
}

func (a *Aggregator) MaxDepth() int {
	return a.options.MaxDepth
}

func (a *Aggregator) market(market string) (*marketAggregator, bool) {
	value, ok := a.markets.Load(market)
	if ok {
		return value.(*marketAggregator), true
	}
	return nil, false
}

func (a *Aggregator) ensureMarket(market string) *marketAggregator {
	if state, ok := a.market(market); ok {
		return state
	}
	state := &marketAggregator{
		state: *newMarketState(market, a.options.Now().UnixMilli()),
	}
	state.version.Store(1)
	actual, _ := a.markets.LoadOrStore(market, state)
	return actual.(*marketAggregator)
}

func newMarketState(market string, timestamp int64) *marketState {
	return &marketState{
		market:    market,
		timestamp: timestamp,
		orders:    make(map[engine.OrderID]restingOrder),
		bids:      newPriceBook(true),
		asks:      newPriceBook(false),
		candles:   make(map[int64]*Candle),
		rules:     engine.DefaultMarketRules(),
	}
}

func (s *marketState) applyOrderLocked(order engine.OrderSnapshot, collectDeltas bool) []DepthDelta {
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
		if oldOrder.quantity == order.Size {
			return nil
		}
		s.adjustLevelLocked(newSide, order.Price, order.Size-oldOrder.quantity)
		if !collectDeltas {
			return nil
		}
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

	if !collectDeltas {
		return nil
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

func (s *marketState) adjustLevelLocked(side Side, price engine.PriceTicks, delta engine.QtyLots) {
	book := s.bids
	if side == SideAsk {
		book = s.asks
	}
	quantity, err := fixedpoint.AddInt64(int64(book.quantity(price)), int64(delta))
	if err != nil || quantity <= 0 {
		book.remove(price)
		if side == SideBid && price == s.bestBid {
			s.bestBid = s.bids.bestPrice()
		}
		if side == SideAsk && price == s.bestAsk {
			s.bestAsk = s.asks.bestPrice()
		}
		return
	}
	book.set(price, engine.QtyLots(quantity))
	if side == SideBid && (s.bestBid == 0 || price > s.bestBid) {
		s.bestBid = price
	}
	if side == SideAsk && (s.bestAsk == 0 || price < s.bestAsk) {
		s.bestAsk = price
	}
}

func (s *marketState) levelQuantityLocked(side Side, price engine.PriceTicks) engine.QtyLots {
	if side == SideBid {
		return s.bids.quantity(price)
	}
	return s.asks.quantity(price)
}

func (s *marketState) applyTradeLocked(
	trade engine.TradeEvent,
	now func() time.Time,
	maxCandles int,
) error {
	if trade.Price <= 0 || trade.Size <= 0 {
		return nil
	}
	timestamp := timestampMillis(trade.Timestamp)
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
	baseVolume, err := fixedpoint.AddInt64(int64(s.ticker.BaseVolume), int64(trade.Size))
	if err != nil {
		return err
	}
	quoteVolume, err := fixedpoint.AddInt64(int64(s.ticker.QuoteVolume), int64(trade.QuoteUnits))
	if err != nil {
		return err
	}
	s.ticker.BaseVolume = engine.QtyLots(baseVolume)
	s.ticker.QuoteVolume = engine.QuoteUnits(quoteVolume)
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
	candleBaseVolume, err := fixedpoint.AddInt64(int64(candle.BaseVolume), int64(trade.Size))
	if err != nil {
		return err
	}
	candleQuoteVolume, err := fixedpoint.AddInt64(int64(candle.QuoteVolume), int64(trade.QuoteUnits))
	if err != nil {
		return err
	}
	candle.BaseVolume = engine.QtyLots(candleBaseVolume)
	candle.QuoteVolume = engine.QuoteUnits(candleQuoteVolume)
	s.trimCandlesLocked(maxCandles)
	return nil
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
		Version:      SnapshotVersion,
		Market:       s.market,
		PriceScale:   s.rules.PriceScale,
		QtyScale:     s.rules.QtyScale,
		QuoteScale:   s.rules.QuoteScale,
		ScaleVersion: s.rules.ScaleVersion,
		Sequence:     s.sequence,
		Timestamp:    s.timestamp,
		Ticker:       s.currentTickerLocked(),
		Bids:         s.bids.levels(depth),
		Asks:         s.asks.levels(depth),
		Candles:      candles,
	}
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
		QuoteUnits:    trade.QuoteUnits,
		AggressorSide: side,
		Timestamp:     timestamp,
	}
}

func eventTimestamp(event engine.Event, now func() time.Time) int64 {
	switch event.Kind {
	case engine.EventKindOrderState:
		if event.Order.Timestamp > 0 {
			return timestampMillis(event.Order.Timestamp)
		}
	case engine.EventKindTrade:
		if event.Trade.Timestamp > 0 {
			return timestampMillis(event.Trade.Timestamp)
		}
	}
	return now().UnixMilli()
}

func timestampMillis(timestamp int64) int64 {
	switch {
	case timestamp >= 100_000_000_000_000_000:
		return timestamp / int64(time.Millisecond/time.Nanosecond)
	case timestamp >= 100_000_000_000_000:
		return timestamp / int64(time.Millisecond/time.Microsecond)
	default:
		return timestamp
	}
}
