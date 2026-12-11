package sequencer

import (
	"fmt"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
)

type applyMatchBatch struct {
	positions []int
	requests  []submitRequest
	indexes   []uint64
	states    []shardedCommandState
	done      chan<- struct{}
}

type applyMatchCompletion struct {
	position        int
	trades          []engine.TradeEvent
	orderOpen       bool
	orderStateKnown bool
	err             error
}

type marketApplyWorker struct {
	id      int
	markets map[string]*Market
	tasks   chan applyMatchBatch
}

func newMarketApplyWorker(
	id int,
	markets map[string]*Market,
	queueDepth int,
) *marketApplyWorker {
	if queueDepth <= 0 {
		queueDepth = 64
	}
	return &marketApplyWorker{
		id:      id,
		markets: markets,
		tasks:   make(chan applyMatchBatch, queueDepth),
	}
}

func (w *marketApplyWorker) run() {
	for task := range w.tasks {
		for _, position := range task.positions {
			request := &task.requests[position]
			market := w.markets[request.transaction.Command.Market]
			if market == nil {
				task.states[position].completion = applyMatchCompletion{
					position: position,
					err:      fmt.Errorf("sequencer: no market worker for %q", request.transaction.Command.Market),
				}
				task.states[position].done.Store(true)
				continue
			}
			outcome, err := market.executeMatch(&applyRequest{
				index:       task.indexes[position],
				transaction: request.transaction,
				request:     *request,
			})
			task.states[position].completion = applyMatchCompletion{
				position:        position,
				trades:          outcome.trades,
				orderOpen:       outcome.orderOpen,
				orderStateKnown: outcome.orderStateKnown,
				err:             err,
			}
			task.states[position].done.Store(true)
		}
		task.done <- struct{}{}
	}
}

func marketApplyWorkerID(market string, workers int) int {
	if workers <= 1 {
		return 0
	}
	const (
		offset32 = 2166136261
		prime32  = 16777619
	)
	hash := uint32(offset32)
	for i := 0; i < len(market); i++ {
		hash ^= uint32(market[i])
		hash *= prime32
	}
	return int(hash % uint32(workers))
}
