package sequencer

import (
	"fmt"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
)

type applyMatchTask struct {
	position int
	index    uint64
	request  submitRequest
	resultCh chan<- applyMatchCompletion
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
	tasks   chan applyMatchTask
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
		tasks:   make(chan applyMatchTask, queueDepth),
	}
}

func (w *marketApplyWorker) run() {
	for task := range w.tasks {
		market := w.markets[task.request.transaction.Command.Market]
		if market == nil {
			task.resultCh <- applyMatchCompletion{
				position: task.position,
				err:      fmt.Errorf("sequencer: no market worker for %q", task.request.transaction.Command.Market),
			}
			continue
		}
		outcome, err := market.executeMatch(&applyRequest{
			index:       task.index,
			transaction: task.request.transaction,
			request:     task.request,
		})
		task.resultCh <- applyMatchCompletion{
			position:        task.position,
			trades:          outcome.trades,
			orderOpen:       outcome.orderOpen,
			orderStateKnown: outcome.orderStateKnown,
			err:             err,
		}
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
