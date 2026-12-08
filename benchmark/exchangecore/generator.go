package exchangecore

import (
	"fmt"
	"math"
	"sort"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
)

type CommandKind uint8

const (
	CommandPlace CommandKind = iota + 1
	CommandCancel
	CommandMove
	CommandReduce
)

func (k CommandKind) String() string {
	switch k {
	case CommandPlace:
		return "place"
	case CommandCancel:
		return "cancel"
	case CommandMove:
		return "move"
	case CommandReduce:
		return "reduce"
	default:
		return "unknown"
	}
}

type BenchmarkOrderType uint8

const (
	BenchmarkGTC BenchmarkOrderType = iota + 1
	BenchmarkIOC
	BenchmarkFOKBudget
)

func (t BenchmarkOrderType) String() string {
	switch t {
	case BenchmarkGTC:
		return "GTC"
	case BenchmarkIOC:
		return "IOC"
	case BenchmarkFOKBudget:
		return "FOK_BUDGET"
	default:
		return "UNKNOWN"
	}
}

type Command struct {
	Seq       uint64
	OrderID   engine.OrderID
	UserID    int64
	Symbol    int
	Kind      CommandKind
	OrderType BenchmarkOrderType
	Bid       bool
	Price     engine.PriceTicks
	Size      engine.QtyLots
	NewSize   engine.QtyLots
	Timestamp int64
}

type CommandMix struct {
	GTC    float64
	IOC    float64
	Cancel float64
	Move   float64
	Reduce float64
	FOKB   float64
}

func ExchangeCoreMix() CommandMix {
	// The published exchange-core single-symbol run reports
	// 9% GTC / 3% IOC / 6% cancel / 82% move. A small reduce and FOK-budget
	// fraction is supported and included in the remaining liquidity-taking flow.
	return CommandMix{
		GTC:    0.09,
		IOC:    0.029,
		Cancel: 0.06,
		Move:   0.818,
		Reduce: 0.0025,
		FOKB:   0.0005,
	}
}

type GeneratorConfig struct {
	Plan         DataPlan
	Seed         int64
	PriceStart   engine.PriceTicks
	PriceRange   int
	StableDepth  int
	LifecycleGap engine.PriceTicks
	Mix          CommandMix
}

func DefaultGeneratorConfig(plan DataPlan, seed int64) GeneratorConfig {
	return GeneratorConfig{
		Plan:         plan,
		Seed:         seed,
		PriceStart:   100_000,
		PriceRange:   1_000,
		StableDepth:  3,
		LifecycleGap: 100,
		Mix:          ExchangeCoreMix(),
	}
}

type Workload struct {
	Plan      DataPlan      `json:"plan"`
	Fill      []Command     `json:"-"`
	Benchmark []Command     `json:"-"`
	Stats     WorkloadStats `json:"stats"`
}

type WorkloadStats struct {
	GTC             int `json:"gtc"`
	IOC             int `json:"ioc"`
	FOKBudget       int `json:"fok_budget"`
	Cancel          int `json:"cancel"`
	Move            int `json:"move"`
	Reduce          int `json:"reduce"`
	TradeCandidates int `json:"trade_candidates"`
}

type generatedOrder struct {
	id          engine.OrderID
	userID      int64
	symbol      int
	bid         bool
	price       engine.PriceTicks
	size        engine.QtyLots
	activeIndex int
	active      bool
}

type workloadGenerator struct {
	cfg         GeneratorConfig
	rng         splitMix64
	weights     []float64
	active      [][]*generatedOrder
	nextOrderID uint64
	sequence    uint64
	stats       WorkloadStats
}

func GenerateWorkload(cfg GeneratorConfig) (Workload, error) {
	if err := validateGeneratorConfig(cfg); err != nil {
		return Workload{}, err
	}
	generator := &workloadGenerator{
		cfg:     cfg,
		rng:     splitMix64{state: uint64(cfg.Seed)},
		active:  make([][]*generatedOrder, cfg.Plan.Symbols),
		weights: paretoWeights(cfg.Plan.Symbols, uint64(cfg.Seed)),
	}

	prefill := cfg.Plan.EffectivePrefillOrders()
	fill := make([]Command, 0, prefill)
	for i := 0; i < prefill; i++ {
		symbol := generator.pickSymbol()
		stable := i%3 != 0
		command := generator.newPrefillOrder(symbol, stable)
		fill = append(fill, command)
		if !stable {
			generator.track(command)
		}
	}

	benchmark := make([]Command, 0, cfg.Plan.BenchmarkCommands)
	for i := 0; i < cfg.Plan.BenchmarkCommands; i++ {
		benchmark = append(benchmark, generator.nextBenchmarkCommand())
	}

	workload := Workload{
		Plan:      cfg.Plan,
		Fill:      fill,
		Benchmark: benchmark,
		Stats:     generator.stats,
	}
	return workload, nil
}

func validateGeneratorConfig(cfg GeneratorConfig) error {
	if cfg.Plan.Symbols < 1 {
		return fmt.Errorf("generator: symbols must be positive")
	}
	if cfg.Plan.Users < 1 {
		return fmt.Errorf("generator: users must be positive")
	}
	if cfg.Plan.BenchmarkCommands < 0 {
		return fmt.Errorf("generator: benchmark commands must be non-negative")
	}
	if cfg.PriceStart <= 0 || cfg.PriceRange <= 0 {
		return fmt.Errorf("generator: price range must be positive")
	}
	total := cfg.Mix.GTC + cfg.Mix.IOC + cfg.Mix.Cancel + cfg.Mix.Move + cfg.Mix.Reduce + cfg.Mix.FOKB
	if total <= 0 {
		return fmt.Errorf("generator: command mix must be positive")
	}
	return nil
}

func (g *workloadGenerator) newPrefillOrder(symbol int, stable bool) Command {
	g.sequence++
	g.nextOrderID++
	bid := g.rng.Intn(2) == 0
	mid := g.cfg.PriceStart + engine.PriceTicks(symbol%1000)
	var price engine.PriceTicks
	if stable {
		if bid {
			price = mid - 1 - engine.PriceTicks(g.rng.Intn(g.cfg.StableDepth+1))
		} else {
			price = mid + 1 + engine.PriceTicks(g.rng.Intn(g.cfg.StableDepth+1))
		}
	} else {
		if bid {
			price = mid - g.cfg.LifecycleGap - engine.PriceTicks(g.rng.Intn(g.cfg.PriceRange))
		} else {
			price = mid + g.cfg.LifecycleGap + engine.PriceTicks(g.rng.Intn(g.cfg.PriceRange))
		}
	}
	size := engine.QtyLots(1 + g.rng.Intn(36))
	g.stats.GTC++

	return Command{
		Seq:       g.sequence,
		OrderID:   engine.OrderID(g.nextOrderID),
		UserID:    g.pickUser(),
		Symbol:    symbol,
		Kind:      CommandPlace,
		OrderType: BenchmarkGTC,
		Bid:       bid,
		Price:     price,
		Size:      size,
		Timestamp: int64(g.sequence),
	}
}

func (g *workloadGenerator) nextBenchmarkCommand() Command {
	if g.cfg.Plan.AvalancheIOC {
		return g.avalancheCommand()
	}

	r := g.rng.Float64()
	switch {
	case r < g.cfg.Mix.GTC:
		return g.newLifecycleOrder()
	case r < g.cfg.Mix.GTC+g.cfg.Mix.IOC:
		return g.newInstantOrder(false)
	case r < g.cfg.Mix.GTC+g.cfg.Mix.IOC+g.cfg.Mix.Cancel:
		return g.cancelCommand()
	case r < g.cfg.Mix.GTC+g.cfg.Mix.IOC+g.cfg.Mix.Cancel+g.cfg.Mix.Move:
		return g.moveCommand()
	case r < g.cfg.Mix.GTC+g.cfg.Mix.IOC+g.cfg.Mix.Cancel+g.cfg.Mix.Move+g.cfg.Mix.Reduce:
		return g.reduceCommand()
	default:
		return g.newInstantOrder(true)
	}
}

func (g *workloadGenerator) newLifecycleOrder() Command {
	symbol := g.pickSymbol()
	command := g.newPrefillOrder(symbol, false)
	g.track(command)
	return command
}

func (g *workloadGenerator) newInstantOrder(fokBudget bool) Command {
	g.sequence++
	g.nextOrderID++
	symbol := g.pickSymbol()
	bid := g.rng.Intn(2) == 0
	mid := g.cfg.PriceStart + engine.PriceTicks(symbol%1000)
	size := engine.QtyLots(1 + g.rng.Intn(36))
	orderType := BenchmarkIOC
	price := mid + 10
	if !bid {
		price = mid - 10
	}
	if fokBudget {
		orderType = BenchmarkFOKBudget
		g.stats.FOKBudget++
	} else {
		g.stats.IOC++
	}
	g.stats.TradeCandidates++
	return Command{
		Seq:       g.sequence,
		OrderID:   engine.OrderID(g.nextOrderID),
		UserID:    g.pickUser(),
		Symbol:    symbol,
		Kind:      CommandPlace,
		OrderType: orderType,
		Bid:       bid,
		Price:     price,
		Size:      size,
		Timestamp: int64(g.sequence),
	}
}

func (g *workloadGenerator) avalancheCommand() Command {
	g.sequence++
	g.nextOrderID++
	symbol := g.pickSymbol()
	bid := g.rng.Intn(2) == 0
	mid := g.cfg.PriceStart + engine.PriceTicks(symbol%1000)
	price := mid + 100
	if !bid {
		price = mid - 100
	}
	g.stats.IOC++
	g.stats.TradeCandidates++
	return Command{
		Seq:       g.sequence,
		OrderID:   engine.OrderID(g.nextOrderID),
		UserID:    g.pickUser(),
		Symbol:    symbol,
		Kind:      CommandPlace,
		OrderType: BenchmarkIOC,
		Bid:       bid,
		Price:     price,
		Size:      engine.QtyLots(100 + g.rng.Intn(901)),
		Timestamp: int64(g.sequence),
	}
}

func (g *workloadGenerator) cancelCommand() Command {
	order := g.pickActive()
	if order == nil {
		return g.newLifecycleOrder()
	}
	g.removeActive(order)
	g.sequence++
	g.stats.Cancel++
	return Command{
		Seq:       g.sequence,
		OrderID:   order.id,
		UserID:    order.userID,
		Symbol:    order.symbol,
		Kind:      CommandCancel,
		Timestamp: int64(g.sequence),
	}
}

func (g *workloadGenerator) moveCommand() Command {
	order := g.pickActive()
	if order == nil {
		return g.newLifecycleOrder()
	}
	g.sequence++
	mid := g.cfg.PriceStart + engine.PriceTicks(order.symbol%1000)
	if order.bid {
		order.price = mid - g.cfg.LifecycleGap - engine.PriceTicks(g.rng.Intn(g.cfg.PriceRange))
	} else {
		order.price = mid + g.cfg.LifecycleGap + engine.PriceTicks(g.rng.Intn(g.cfg.PriceRange))
	}
	g.stats.Move++
	return Command{
		Seq:       g.sequence,
		OrderID:   order.id,
		UserID:    order.userID,
		Symbol:    order.symbol,
		Kind:      CommandMove,
		Bid:       order.bid,
		Price:     order.price,
		Size:      order.size,
		NewSize:   order.size,
		Timestamp: int64(g.sequence),
	}
}

func (g *workloadGenerator) reduceCommand() Command {
	order := g.pickActive()
	if order == nil {
		return g.newLifecycleOrder()
	}
	g.sequence++
	reduceBy := 1 + g.rng.Intn(maxInt(1, int(order.size)-1))
	if engine.QtyLots(reduceBy) >= order.size {
		reduceBy = int(order.size) - 1
	}
	if reduceBy < 1 {
		g.removeActive(order)
		g.sequence++
		g.stats.Cancel++
		return Command{
			Seq:       g.sequence,
			OrderID:   order.id,
			UserID:    order.userID,
			Symbol:    order.symbol,
			Kind:      CommandCancel,
			Timestamp: int64(g.sequence),
		}
	}
	order.size -= engine.QtyLots(reduceBy)
	g.stats.Reduce++
	return Command{
		Seq:       g.sequence,
		OrderID:   order.id,
		UserID:    order.userID,
		Symbol:    order.symbol,
		Kind:      CommandReduce,
		Bid:       order.bid,
		Price:     order.price,
		Size:      engine.QtyLots(reduceBy),
		NewSize:   order.size,
		Timestamp: int64(g.sequence),
	}
}

func (g *workloadGenerator) track(command Command) {
	order := &generatedOrder{
		id:          command.OrderID,
		userID:      command.UserID,
		symbol:      command.Symbol,
		bid:         command.Bid,
		price:       command.Price,
		size:        command.Size,
		activeIndex: len(g.active[command.Symbol]),
		active:      true,
	}
	g.active[command.Symbol] = append(g.active[command.Symbol], order)
}

func (g *workloadGenerator) pickActive() *generatedOrder {
	for attempts := 0; attempts < 32; attempts++ {
		symbol := g.pickSymbol()
		orders := g.active[symbol]
		if len(orders) == 0 {
			continue
		}
		return orders[g.rng.Intn(len(orders))]
	}
	for symbol := range g.active {
		if len(g.active[symbol]) > 0 {
			return g.active[symbol][g.rng.Intn(len(g.active[symbol]))]
		}
	}
	return nil
}

func (g *workloadGenerator) removeActive(target *generatedOrder) {
	if target == nil || !target.active {
		return
	}
	orders := g.active[target.symbol]
	index := target.activeIndex
	last := len(orders) - 1
	if index != last {
		orders[index] = orders[last]
		orders[index].activeIndex = index
	}
	orders[last] = nil
	g.active[target.symbol] = orders[:last]
	target.active = false
}

func (g *workloadGenerator) pickSymbol() int {
	target := g.rng.Float64()
	index := sort.SearchFloat64s(g.weights, target)
	if index >= len(g.weights) {
		index = len(g.weights) - 1
	}
	return index
}

func (g *workloadGenerator) pickUser() int64 {
	return int64(1 + g.rng.Intn(g.cfg.Plan.Users))
}

func paretoWeights(size int, seed uint64) []float64 {
	if size <= 0 {
		return nil
	}
	rng := splitMix64{state: seed ^ 0x9e3779b97f4a7c15}
	raw := make([]float64, size)
	var total float64
	const alpha = 1.5
	for i := range raw {
		u := rng.Float64()
		if u < 1e-12 {
			u = 1e-12
		}
		value := math.Pow(u, -1/alpha)
		raw[i] = value
		total += value
	}
	cumulative := make([]float64, size)
	var running float64
	for i, value := range raw {
		running += value / total
		cumulative[i] = running
	}
	cumulative[size-1] = 1
	return cumulative
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

type splitMix64 struct {
	state uint64
}

func (r *splitMix64) Uint64() uint64 {
	r.state += 0x9e3779b97f4a7c15
	z := r.state
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

func (r *splitMix64) Intn(n int) int {
	if n <= 1 {
		return 0
	}
	return int(r.Uint64() % uint64(n))
}

func (r *splitMix64) Float64() float64 {
	return float64(r.Uint64()>>11) / float64(1<<53)
}
