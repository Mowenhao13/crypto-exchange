package exchangecore

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/anishathalye/porcupine"
)

type mpscOrderOpInput struct {
	Kind string
	ID   engine.OrderID
}

type mpscOrderOpOutput struct {
	Success bool
}

// TestEngineSubmitSyncMPSCIsLinearizable verifies the MPSC ring-buffer data
// plane under concurrent producers targeting a single matching worker.
// Linearization point: MPSC slot reservation order followed by single-writer
// orderbook execution. Journaled mode additionally requires WAL durability
// before the same FIFO apply and completion.
func TestEngineSubmitSyncMPSCIsLinearizable(t *testing.T) {
	testEngineSubmitSyncLinearizable(t, false)
}

func TestEngineSubmitSyncMPSCJournalPipelineIsLinearizable(t *testing.T) {
	testEngineSubmitSyncLinearizable(t, true)
}

func testEngineSubmitSyncLinearizable(t *testing.T, journaling bool) {
	const orderCount = 12

	plan := DataPlan{
		Name:                   "mpsc-porcupine-test",
		Symbols:                1,
		Users:                  16,
		Accounts:               32,
		PrefillOrders:          0,
		BenchmarkCommands:      0,
		SymbolMode:             SymbolSpot,
		PreFillMode:            PreFillOrders,
		ExpectedOrderBookDepth: 32,
	}
	options := EngineOptions{
		MatchingEngines:           1,
		RingBufferSize:            64,
		OrderPoolCapacityBySymbol: []int{orderCount * 2},
	}
	if journaling {
		options.GroupCommitSize = 4
		options.Journaling = true
		options.JournalRoot = t.TempDir()
		options.JournalWriteMode = "async"
		options.JournalPipelineDepth = 4
		options.MaxGroupDuration = 10 * time.Microsecond
	}
	eng, err := NewEngine(plan, options)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	var (
		historyMu sync.Mutex
		history   = make([]porcupine.Operation, 0, orderCount*6)
		clientID  int
	)

	runConcurrent := func(concurrency int, fn func(int) porcupine.Operation) {
		t.Helper()
		start := make(chan struct{})
		results := make(chan porcupine.Operation, concurrency)
		var wg sync.WaitGroup
		wg.Add(concurrency)
		for i := 0; i < concurrency; i++ {
			i := i
			go func() {
				defer wg.Done()
				<-start
				results <- fn(i)
			}()
		}
		close(start)
		wg.Wait()
		close(results)
		for op := range results {
			historyMu.Lock()
			op.ClientId = clientID
			clientID++
			history = append(history, op)
			historyMu.Unlock()
		}
	}

	// Phase 1: concurrent duplicate placements per order ID.
	runConcurrent(orderCount*2, func(idx int) porcupine.Operation {
		id := engine.OrderID(idx/2 + 1)
		call := time.Now().UnixNano()
		err := eng.SubmitSync(context.Background(), Command{
			Seq:       uint64(idx + 1),
			OrderID:   id,
			UserID:    int64(id),
			Symbol:    0,
			Kind:      CommandPlace,
			OrderType: BenchmarkGTC,
			Bid:       true,
			Price:     engine.PriceTicks(1_000 + id),
			Size:      2,
			Timestamp: call,
		})
		return porcupine.Operation{
			Input:  mpscOrderOpInput{Kind: "place", ID: id},
			Call:   call,
			Output: mpscOrderOpOutput{Success: err == nil},
			Return: time.Now().UnixNano(),
		}
	})

	// Phase 2: concurrent moves and cancels across the same order IDs.
	runConcurrent(orderCount*3, func(idx int) porcupine.Operation {
		id := engine.OrderID(idx%orderCount + 1)
		call := time.Now().UnixNano()
		if idx < orderCount {
			err := eng.SubmitSync(context.Background(), Command{
				Seq:       uint64(100 + idx),
				OrderID:   id,
				UserID:    int64(id),
				Symbol:    0,
				Kind:      CommandMove,
				Bid:       true,
				Price:     engine.PriceTicks(900 + id),
				Size:      2,
				NewSize:   3,
				Timestamp: call,
			})
			return porcupine.Operation{
				Input:  mpscOrderOpInput{Kind: "move", ID: id},
				Call:   call,
				Output: mpscOrderOpOutput{Success: err == nil},
				Return: time.Now().UnixNano(),
			}
		}
		err := eng.SubmitSync(context.Background(), Command{
			Seq:       uint64(200 + idx),
			OrderID:   id,
			UserID:    int64(id),
			Symbol:    0,
			Kind:      CommandCancel,
			Timestamp: call,
		})
		return porcupine.Operation{
			Input:  mpscOrderOpInput{Kind: "cancel", ID: id},
			Call:   call,
			Output: mpscOrderOpOutput{Success: err == nil},
			Return: time.Now().UnixNano(),
		}
	})

	model := porcupine.Model{
		Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
			byID := make(map[engine.OrderID][]porcupine.Operation)
			for _, op := range history {
				in := op.Input.(mpscOrderOpInput)
				byID[in.ID] = append(byID[in.ID], op)
			}
			parts := make([][]porcupine.Operation, 0, len(byID))
			for _, part := range byID {
				parts = append(parts, part)
			}
			return parts
		},
		Init: func() interface{} {
			return false
		},
		Step: func(state interface{}, input interface{}, output interface{}) (bool, interface{}) {
			active := state.(bool)
			op := input.(mpscOrderOpInput)
			res := output.(mpscOrderOpOutput)
			switch op.Kind {
			case "place":
				if res.Success != !active {
					return false, state
				}
				return true, active || res.Success
			case "move":
				if res.Success != active {
					return false, state
				}
				return true, active
			case "cancel":
				if res.Success != active {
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

	if res := porcupine.CheckOperationsTimeout(model, history, 5*time.Second); res != porcupine.Ok {
		t.Fatalf("MPSC SubmitSync history is not linearizable: %s", res)
	}
}
