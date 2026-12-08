package httpapi

import (
	"errors"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/observability"
)

func (ex *Exchange) Ready() error {
	ex.mu.RLock()
	defer ex.mu.RUnlock()
	if ex.runtime == nil || ex.runtime.sequencer == nil {
		return errors.New("exchange runtime is unavailable")
	}
	return nil
}

func (ex *Exchange) ObservabilitySnapshot() observability.Snapshot {
	ex.mu.RLock()
	defer ex.mu.RUnlock()

	runtime := ex.runtime
	snapshot := observability.Snapshot{
		Markets: make(map[string]observability.MarketSnapshot, len(ex.orderbooks)),
	}
	for market, book := range ex.orderbooks {
		snapshot.Markets[string(market)] = observability.MarketSnapshot{
			ActiveOrders: book.ActiveOrderCount(),
			BidLevels:    book.BidLevelCount(),
			AskLevels:    book.AskLevelCount(),
		}
	}
	if runtime == nil || runtime.sequencer == nil {
		applyAccountStats(&snapshot, ex.accounts.AccountStats())
		return snapshot
	}

	stats := runtime.sequencer.Stats()
	snapshot.InFlight = stats.InFlight
	snapshot.Accepted = stats.Accepted
	snapshot.Sequenced = stats.Sequenced
	snapshot.RejectedOverload = stats.RejectedOverload
	snapshot.RejectedInFlight = stats.RejectedInFlight
	snapshot.RejectedIngressFull = stats.RejectedIngressFull
	snapshot.WALBatches = stats.WALBatches
	snapshot.WALRecords = stats.WALRecords
	snapshot.MaxObservedBatch = stats.MaxObservedBatch
	snapshot.MaxObservedBatchBytes = stats.MaxObservedBatchBytes
	snapshot.IngressQueueSize = stats.IngressQueueSize
	snapshot.OrderingQueueSize = stats.OrderingQueueSize
	snapshot.LastProgressUnix = stats.LastProgressUnix
	snapshot.TradeCount = ex.tradeCount.Load()
	snapshot.TradeQuantity = float64(ex.tradeQuantityLots.Load())
	applyAccountStats(&snapshot, ex.accounts.AccountStats())
	if runtime.journal != nil {
		snapshot.WALDurableIndex = runtime.journal.DurableIndex()
		if base, err := runtime.journal.BaseIndex(); err == nil {
			snapshot.WALBaseIndex = base
		}
		if last, err := runtime.journal.LastIndex(); err == nil {
			snapshot.WALLastIndex = last
		}
	}
	return snapshot
}

func applyAccountStats(snapshot *observability.Snapshot, stats account.RuntimeStats) {
	snapshot.AccountQueueDepth = stats.QueueDepth
	snapshot.AccountQueueCapacity = stats.QueueCapacity
	snapshot.AccountBatches = stats.Batches
	snapshot.AccountCommands = stats.Commands
	snapshot.AccountDomainErrors = stats.DomainErrors
	snapshot.AccountFailedBatches = stats.FailedBatches
	snapshot.AccountMaxBatch = stats.MaxBatch
	snapshot.AccountBatchDuration = stats.BatchDurationNS
	snapshot.AccountMaxBatchDuration = stats.MaxBatchDurationNS
}
