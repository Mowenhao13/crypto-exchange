package engine

import (
	"sync"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
)

type orderHistoryInput struct {
	Kind string
	ID   OrderID
}

type orderHistoryOutput struct {
	Success bool
}

func TestOrderbookConcurrentPlaceAndCancelIsLinearizable(t *testing.T) {
	const orderCount = 8

	book := NewOrderbook()
	history := make([]porcupine.Operation, 0, orderCount*4)
	var historyMu sync.Mutex
	var clientID int

	runConcurrent := func(concurrency int, operation func(int) porcupine.Operation) {
		t.Helper()
		start := make(chan struct{})
		results := make(chan porcupine.Operation, concurrency)
		var waitGroup sync.WaitGroup
		waitGroup.Add(concurrency)
		for i := 0; i < concurrency; i++ {
			i := i
			go func() {
				defer waitGroup.Done()
				<-start
				results <- operation(i)
			}()
		}
		close(start)
		waitGroup.Wait()
		close(results)
		for operation := range results {
			historyMu.Lock()
			operation.ClientId = clientID
			clientID++
			history = append(history, operation)
			historyMu.Unlock()
		}
	}

	runConcurrent(orderCount*2, func(index int) porcupine.Operation {
		id := OrderID(index/2 + 1)
		call := time.Now().UnixNano()
		order := NewOrderWithID(id, int64(id), 1, true, call)
		_, err := book.PlaceLimitOrder(PriceTicks(1_000+id), order)
		return porcupine.Operation{
			Input:  orderHistoryInput{Kind: "place", ID: id},
			Call:   call,
			Output: orderHistoryOutput{Success: err == nil},
			Return: time.Now().UnixNano(),
		}
	})

	if book.ActiveOrderCount() != orderCount {
		t.Fatalf("active orders after duplicate placement = %d, want %d", book.ActiveOrderCount(), orderCount)
	}

	runConcurrent(orderCount*2, func(index int) porcupine.Operation {
		id := OrderID(index/2 + 1)
		call := time.Now().UnixNano()
		err := book.CancelOrderByIDAt(id, call)
		return porcupine.Operation{
			Input:  orderHistoryInput{Kind: "cancel", ID: id},
			Call:   call,
			Output: orderHistoryOutput{Success: err == nil},
			Return: time.Now().UnixNano(),
		}
	})

	if book.ActiveOrderCount() != 0 {
		t.Fatalf("active orders after duplicate cancellation = %d", book.ActiveOrderCount())
	}

	model := porcupine.Model{
		Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
			byID := make(map[OrderID][]porcupine.Operation)
			for _, operation := range history {
				input := operation.Input.(orderHistoryInput)
				byID[input.ID] = append(byID[input.ID], operation)
			}
			partitions := make([][]porcupine.Operation, 0, len(byID))
			for _, partition := range byID {
				partitions = append(partitions, partition)
			}
			return partitions
		},
		Init: func() interface{} {
			return false
		},
		Step: func(state interface{}, input interface{}, output interface{}) (bool, interface{}) {
			active := state.(bool)
			op := input.(orderHistoryInput)
			result := output.(orderHistoryOutput)
			switch op.Kind {
			case "place":
				if result.Success != !active {
					return false, state
				}
				return true, active || result.Success
			case "cancel":
				if result.Success != active {
					return false, state
				}
				return true, false
			default:
				return false, state
			}
		},
		Equal: func(left, right interface{}) bool {
			return left.(bool) == right.(bool)
		},
	}

	result := porcupine.CheckOperationsTimeout(model, history, 5*time.Second)
	if result != porcupine.Ok {
		t.Fatalf("orderbook history is not linearizable: %s", result)
	}
}
