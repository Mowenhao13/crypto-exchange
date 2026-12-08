package engine

import (
	"encoding/binary"
	"fmt"
	"hash/fnv"
	"math/rand"
	"reflect"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
)

type linearBookOpKind string

const (
	linearBookPlaceLimit  linearBookOpKind = "place-limit"
	linearBookPlaceMarket linearBookOpKind = "place-market"
	linearBookCancel      linearBookOpKind = "cancel"
	linearBookMove        linearBookOpKind = "move"
	linearBookRead        linearBookOpKind = "read"
)

type linearBookInput struct {
	Kind        linearBookOpKind
	ID          OrderID
	UserID      int64
	Bid         bool
	Price       PriceTicks
	Size        QtyLots
	Timestamp   int64
	TimeInForce TimeInForce
}

type linearBookTrade struct {
	MakerID      OrderID
	TakerID      OrderID
	Price        PriceTicks
	Size         QtyLots
	AggressorBid bool
}

type linearBookLevel struct {
	Price  PriceTicks
	Size   QtyLots
	Orders []OrderID
}

type linearBookSnapshot struct {
	Asks []linearBookLevel
	Bids []linearBookLevel
}

type linearBookOutput struct {
	Success  bool
	Trades   []linearBookTrade
	Snapshot *linearBookSnapshot
}

type linearBookOrder struct {
	ID       OrderID
	Bid      bool
	Price    PriceTicks
	Size     QtyLots
	Sequence uint64
}

type linearBookState struct {
	Orders       map[OrderID]linearBookOrder
	NextSequence uint64
}

func TestOrderbookExtendedLinearizability(t *testing.T) {
	history, elapsed := runLinearBookHistory(t, 1, 8, 6)
	assertLinearizableBookHistory(t, history)
	t.Logf("checked %d operations in %s", len(history), elapsed)
}

func TestOrderbookLinearizabilityStress(t *testing.T) {
	rounds := linearizabilityStressRounds
	if testing.Short() {
		rounds = 3
	}

	start := time.Now()
	for seed := int64(1); seed <= int64(rounds); seed++ {
		seed := seed
		t.Run(fmt.Sprintf("seed-%02d", seed), func(t *testing.T) {
			history, elapsed := runLinearBookHistory(
				t,
				seed,
				linearizabilityStressWorkers,
				linearizabilityStressOperationsPerWorker,
			)
			assertLinearizableBookHistory(t, history)
			t.Logf("checked %d operations in %s", len(history), elapsed)
		})
	}
	t.Logf("checked %d randomized histories in %s", rounds, time.Since(start))
}

func TestLinearBookModelRejectsInvalidHistory(t *testing.T) {
	place := linearBookInput{
		Kind:        linearBookPlaceLimit,
		ID:          1,
		UserID:      1,
		Bid:         true,
		Price:       100,
		Size:        1,
		Timestamp:   1,
		TimeInForce: TimeInForceGTC,
	}
	cancel := linearBookInput{Kind: linearBookCancel, ID: 1}
	history := []porcupine.Operation{
		{
			Input:  place,
			Call:   1,
			Output: linearBookOutput{Success: true},
			Return: 2,
		},
		{
			Input:  cancel,
			Call:   3,
			Output: linearBookOutput{Success: true},
			Return: 4,
		},
		{
			Input:  cancel,
			Call:   5,
			Output: linearBookOutput{Success: true},
			Return: 6,
		},
	}
	result := porcupine.CheckOperationsTimeout(linearBookModel(), history, time.Second)
	if result != porcupine.Illegal {
		t.Fatalf("invalid history result = %s, want Illegal", result)
	}
}

func runLinearBookHistory(
	t *testing.T,
	seed int64,
	workerCount int,
	operationsPerWorker int,
) ([]porcupine.Operation, time.Duration) {
	t.Helper()

	book := NewOrderbook()
	rng := rand.New(rand.NewSource(seed))
	nextID := OrderID(seed*100_000 + 1)
	placementIDs := make([]OrderID, 0)
	operationsByWorker := make([][]linearBookInput, workerCount)

	totalOperations := workerCount * operationsPerWorker
	for i := 0; i < totalOperations; i++ {
		worker := i % workerCount
		var input linearBookInput
		draw := rng.Intn(100)
		switch {
		case draw < 54:
			input = newLinearLimitInput(rng, &nextID, placementIDs)
			placementIDs = append(placementIDs, input.ID)
		case draw < 76:
			input = newLinearMarketInput(rng, &nextID)
			placementIDs = append(placementIDs, input.ID)
		case draw < 84 && len(placementIDs) > 0:
			input = linearBookInput{
				Kind: linearBookCancel,
				ID:   placementIDs[rng.Intn(len(placementIDs))],
			}
		case draw < 92 && len(placementIDs) > 0:
			input = linearBookInput{
				Kind:  linearBookMove,
				ID:    placementIDs[rng.Intn(len(placementIDs))],
				Price: PriceTicks(95 + rng.Intn(11)),
				Size:  QtyLots(1 + rng.Intn(3)),
			}
		default:
			input = linearBookInput{Kind: linearBookRead}
		}
		operationsByWorker[worker] = append(operationsByWorker[worker], input)
	}

	start := time.Now()
	startBarrier := make(chan struct{})
	results := make(chan porcupine.Operation, totalOperations)
	var waitGroup sync.WaitGroup
	waitGroup.Add(workerCount)
	for worker := 0; worker < workerCount; worker++ {
		worker := worker
		inputs := operationsByWorker[worker]
		go func() {
			defer waitGroup.Done()
			<-startBarrier
			for _, input := range inputs {
				results <- runLinearBookOperation(worker, start, book, input)
			}
		}()
	}
	close(startBarrier)
	waitGroup.Wait()
	close(results)

	history := make([]porcupine.Operation, 0, totalOperations+1)
	for operation := range results {
		history = append(history, operation)
	}

	// This read starts after every concurrent operation has returned, so the
	// linearization checker must place it last and match the final book state.
	call := int64(time.Since(start))
	snapshot := normalizeLinearBookSnapshot(book.Snapshot())
	returnAt := int64(time.Since(start))
	if returnAt <= call {
		returnAt = call + 1
	}
	history = append(history, porcupine.Operation{
		ClientId: workerCount,
		Input:    linearBookInput{Kind: linearBookRead},
		Call:     call,
		Output: linearBookOutput{
			Success:  true,
			Snapshot: &snapshot,
		},
		Return: returnAt,
	})

	return history, time.Since(start)
}

func runLinearBookOperation(
	clientID int,
	start time.Time,
	book *Orderbook,
	input linearBookInput,
) porcupine.Operation {
	call := int64(time.Since(start))
	output := linearBookOutput{Success: true}

	switch input.Kind {
	case linearBookPlaceLimit:
		order := NewOrderWithSpec(OrderSpec{
			ID:          input.ID,
			UserID:      input.UserID,
			Size:        input.Size,
			Bid:         input.Bid,
			Timestamp:   input.Timestamp,
			TimeInForce: input.TimeInForce,
		})
		trades, err := book.PlaceLimitOrder(input.Price, order)
		output.Success = err == nil
		output.Trades = normalizeLinearBookTrades(trades)
	case linearBookPlaceMarket:
		order := NewOrderWithSpec(OrderSpec{
			ID:        input.ID,
			UserID:    input.UserID,
			Size:      input.Size,
			Bid:       input.Bid,
			Timestamp: input.Timestamp,
		})
		trades, err := book.PlaceMarketOrder(order)
		output.Success = err == nil
		output.Trades = normalizeLinearBookTrades(trades)
	case linearBookCancel:
		err := book.CancelOrderByIDAt(input.ID, call+1)
		output.Success = err == nil
	case linearBookMove:
		trades, err := book.MoveOrderByIDAt(
			input.ID,
			input.Price,
			input.Size,
			call+1,
		)
		output.Success = err == nil
		output.Trades = normalizeLinearBookTrades(trades)
	case linearBookRead:
		snapshot := normalizeLinearBookSnapshot(book.Snapshot())
		output.Snapshot = &snapshot
	default:
		output.Success = false
	}

	returnAt := int64(time.Since(start))
	if returnAt <= call {
		returnAt = call + 1
	}
	return porcupine.Operation{
		ClientId: clientID,
		Input:    input,
		Call:     call,
		Output:   output,
		Return:   returnAt,
	}
}

func newLinearLimitInput(
	rng *rand.Rand,
	nextID *OrderID,
	placementIDs []OrderID,
) linearBookInput {
	id := *nextID
	*nextID = *nextID + 1
	if len(placementIDs) > 0 && rng.Intn(100) < 12 {
		id = placementIDs[rng.Intn(len(placementIDs))]
	}

	timeInForce := TimeInForceGTC
	switch draw := rng.Intn(100); {
	case draw < 18:
		timeInForce = TimeInForceIOC
	case draw < 30:
		timeInForce = TimeInForceFOK
	}

	return linearBookInput{
		Kind:        linearBookPlaceLimit,
		ID:          id,
		UserID:      int64(id%7 + 1),
		Bid:         rng.Intn(2) == 0,
		Price:       PriceTicks(95 + rng.Intn(11)),
		Size:        QtyLots(1 + rng.Intn(3)),
		Timestamp:   int64(id),
		TimeInForce: timeInForce,
	}
}

func newLinearMarketInput(rng *rand.Rand, nextID *OrderID) linearBookInput {
	id := *nextID
	*nextID = *nextID + 1
	return linearBookInput{
		Kind:      linearBookPlaceMarket,
		ID:        id,
		UserID:    int64(id%7 + 1),
		Bid:       rng.Intn(2) == 0,
		Size:      QtyLots(1 + rng.Intn(3)),
		Timestamp: int64(id),
	}
}

func normalizeLinearBookTrades(trades []TradeEvent) []linearBookTrade {
	if len(trades) == 0 {
		return nil
	}
	normalized := make([]linearBookTrade, len(trades))
	for i, trade := range trades {
		normalized[i] = linearBookTrade{
			Price:        trade.Price,
			Size:         trade.Size,
			AggressorBid: trade.AggressorBid,
		}
		if trade.AggressorBid {
			normalized[i].TakerID = trade.BidOrder.ID
			normalized[i].MakerID = trade.AskOrder.ID
		} else {
			normalized[i].TakerID = trade.AskOrder.ID
			normalized[i].MakerID = trade.BidOrder.ID
		}
	}
	return normalized
}

func normalizeLinearBookSnapshot(snapshot BookSnapshot) linearBookSnapshot {
	return linearBookSnapshot{
		Asks: normalizeLinearBookLevels(snapshot.Asks),
		Bids: normalizeLinearBookLevels(snapshot.Bids),
	}
}

func normalizeLinearBookLevels(levels []BookLevel) []linearBookLevel {
	if len(levels) == 0 {
		return nil
	}
	normalized := make([]linearBookLevel, len(levels))
	for i, level := range levels {
		orderIDs := make([]OrderID, len(level.Orders))
		for j, order := range level.Orders {
			orderIDs[j] = order.ID
		}
		normalized[i] = linearBookLevel{
			Price:  level.Price,
			Size:   level.TotalVolume,
			Orders: orderIDs,
		}
	}
	return normalized
}

func assertLinearizableBookHistory(t *testing.T, history []porcupine.Operation) {
	t.Helper()
	result := porcupine.CheckOperationsTimeout(
		linearBookModel(),
		history,
		linearizabilityStressTimeout,
	)
	if result != porcupine.Ok {
		t.Fatalf("orderbook history is not linearizable: %s", result)
	}
}

func linearBookModel() porcupine.Model {
	return porcupine.Model{
		Init: func() interface{} {
			return linearBookState{Orders: make(map[OrderID]linearBookOrder)}
		},
		Step: func(state interface{}, input interface{}, output interface{}) (bool, interface{}) {
			next := cloneLinearBookState(state.(linearBookState))
			expected := applyLinearBookOperation(&next, input.(linearBookInput))
			if !reflect.DeepEqual(expected, output.(linearBookOutput)) {
				return false, state
			}
			return true, next
		},
		Equal: func(left, right interface{}) bool {
			return reflect.DeepEqual(left, right)
		},
		Hash: linearBookStateHash,
	}
}

func cloneLinearBookState(state linearBookState) linearBookState {
	orders := make(map[OrderID]linearBookOrder, len(state.Orders))
	for id, order := range state.Orders {
		orders[id] = order
	}
	return linearBookState{Orders: orders, NextSequence: state.NextSequence}
}

func linearBookStateHash(value interface{}) uint64 {
	state := value.(linearBookState)
	hasher := fnv.New64a()
	_ = binary.Write(hasher, binary.LittleEndian, state.NextSequence)

	ids := make([]OrderID, 0, len(state.Orders))
	for id := range state.Orders {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		order := state.Orders[id]
		_ = binary.Write(hasher, binary.LittleEndian, id)
		if order.Bid {
			_, _ = hasher.Write([]byte{1})
		} else {
			_, _ = hasher.Write([]byte{0})
		}
		_ = binary.Write(hasher, binary.LittleEndian, order.Price)
		_ = binary.Write(hasher, binary.LittleEndian, order.Size)
		_ = binary.Write(hasher, binary.LittleEndian, order.Sequence)
	}
	return hasher.Sum64()
}

func applyLinearBookOperation(state *linearBookState, input linearBookInput) linearBookOutput {
	switch input.Kind {
	case linearBookPlaceLimit, linearBookPlaceMarket:
		if _, exists := state.Orders[input.ID]; exists {
			return linearBookOutput{Success: false}
		}
		timeInForce := input.TimeInForce
		if input.Kind == linearBookPlaceMarket {
			timeInForce = TimeInForceIOC
		}
		if timeInForce == TimeInForceFOK &&
			linearBookCrossingVolume(*state, input) < input.Size {
			return linearBookOutput{Success: true}
		}

		trades, remaining := linearBookMatch(state, input)
		if input.Kind == linearBookPlaceLimit &&
			timeInForce == TimeInForceGTC &&
			remaining > 0 {
			order := linearBookOrder{
				ID:       input.ID,
				Bid:      input.Bid,
				Price:    input.Price,
				Size:     remaining,
				Sequence: state.NextSequence,
			}
			state.NextSequence++
			state.Orders[input.ID] = order
		}
		return linearBookOutput{Success: true, Trades: trades}
	case linearBookCancel:
		if _, exists := state.Orders[input.ID]; !exists {
			return linearBookOutput{Success: false}
		}
		delete(state.Orders, input.ID)
		return linearBookOutput{Success: true}
	case linearBookMove:
		existing, exists := state.Orders[input.ID]
		if !exists {
			return linearBookOutput{Success: false}
		}
		input.Bid = existing.Bid
		delete(state.Orders, input.ID)
		trades, remaining := linearBookMatch(state, input)
		if remaining > 0 {
			state.Orders[input.ID] = linearBookOrder{
				ID:       input.ID,
				Bid:      input.Bid,
				Price:    input.Price,
				Size:     remaining,
				Sequence: state.NextSequence,
			}
			state.NextSequence++
		}
		return linearBookOutput{Success: true, Trades: trades}
	case linearBookRead:
		snapshot := linearBookSnapshotFromState(*state)
		return linearBookOutput{Success: true, Snapshot: &snapshot}
	default:
		return linearBookOutput{Success: false}
	}
}

func linearBookCrossingVolume(state linearBookState, input linearBookInput) QtyLots {
	makers := sortedLinearBookMakers(state, input.Bid)
	var total QtyLots
	for _, maker := range makers {
		if !linearBookCrosses(input, maker.Price) || total >= input.Size {
			break
		}
		total += maker.Size
	}
	return total
}

func linearBookMatch(
	state *linearBookState,
	input linearBookInput,
) ([]linearBookTrade, QtyLots) {
	remaining := input.Size
	var trades []linearBookTrade
	for remaining > 0 {
		makers := sortedLinearBookMakers(*state, input.Bid)
		if len(makers) == 0 {
			break
		}
		maker := makers[0]
		if !linearBookCrosses(input, maker.Price) {
			break
		}

		size := remaining
		if maker.Size < size {
			size = maker.Size
		}
		trade := linearBookTrade{
			MakerID:      maker.ID,
			TakerID:      input.ID,
			Price:        maker.Price,
			Size:         size,
			AggressorBid: input.Bid,
		}
		trades = append(trades, trade)
		remaining -= size
		maker.Size -= size
		if maker.Size <= 0 {
			delete(state.Orders, maker.ID)
		} else {
			state.Orders[maker.ID] = maker
		}
	}
	return trades, remaining
}

func sortedLinearBookMakers(state linearBookState, incomingBid bool) []linearBookOrder {
	makers := make([]linearBookOrder, 0)
	for _, order := range state.Orders {
		if order.Bid != incomingBid {
			makers = append(makers, order)
		}
	}
	sort.Slice(makers, func(i, j int) bool {
		if makers[i].Price != makers[j].Price {
			if incomingBid {
				return makers[i].Price < makers[j].Price
			}
			return makers[i].Price > makers[j].Price
		}
		return makers[i].Sequence < makers[j].Sequence
	})
	return makers
}

func linearBookCrosses(input linearBookInput, makerPrice PriceTicks) bool {
	if input.Kind == linearBookPlaceMarket {
		return true
	}
	if input.Bid {
		return makerPrice <= input.Price
	}
	return makerPrice >= input.Price
}

func linearBookSnapshotFromState(state linearBookState) linearBookSnapshot {
	var snapshot linearBookSnapshot
	for _, bid := range []bool{false, true} {
		byPrice := make(map[PriceTicks][]linearBookOrder)
		for _, order := range state.Orders {
			if order.Bid == bid {
				byPrice[order.Price] = append(byPrice[order.Price], order)
			}
		}
		prices := make([]PriceTicks, 0, len(byPrice))
		for price := range byPrice {
			prices = append(prices, price)
		}
		sort.Slice(prices, func(i, j int) bool {
			if bid {
				return prices[i] > prices[j]
			}
			return prices[i] < prices[j]
		})
		for _, price := range prices {
			orders := byPrice[price]
			sort.Slice(orders, func(i, j int) bool {
				return orders[i].Sequence < orders[j].Sequence
			})
			level := linearBookLevel{Price: price}
			for _, order := range orders {
				level.Size += order.Size
				level.Orders = append(level.Orders, order.ID)
			}
			if bid {
				snapshot.Bids = append(snapshot.Bids, level)
			} else {
				snapshot.Asks = append(snapshot.Asks, level)
			}
		}
	}
	return snapshot
}
