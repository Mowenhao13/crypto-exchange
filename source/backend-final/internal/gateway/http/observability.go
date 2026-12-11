package httpapi

import (
	"errors"
	"sort"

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
	batchPool := ex.batchPoolSnapshot()
	ex.mu.RLock()
	defer ex.mu.RUnlock()

	runtime := ex.runtime
	type publishedMarket struct {
		name    string
		metrics observability.MarketSnapshot
	}
	snapshot := observability.Snapshot{
		Markets:              make(map[string]observability.MarketSnapshot, min(256, len(ex.orderbooks))),
		BatchPoolWorkers:     batchPool.RunningWorkers,
		BatchPoolIdleWorkers: batchPool.IdleWorkers,
		BatchPoolQueued:      batchPool.QueuedTasks,
		BatchPoolPending:     batchPool.PendingTasks,
		BatchPoolCapacity:    batchPool.Capacity,
	}
	published := make([]publishedMarket, 0, len(ex.orderbooks))
	snapshot.ConfiguredMarkets = len(ex.orderbooks)
	for market, book := range ex.orderbooks {
		metrics := observability.MarketSnapshot{
			ActiveOrders: book.ActiveOrderCount(),
			BidLevels:    book.BidLevelCount(),
			AskLevels:    book.AskLevelCount(),
		}
		snapshot.TotalActiveOrders += metrics.ActiveOrders
		snapshot.TotalBidLevels += metrics.BidLevels
		snapshot.TotalAskLevels += metrics.AskLevels
		if metrics.ActiveOrders > 0 {
			snapshot.ActiveMarkets++
		}
		if metrics.ActiveOrders > 0 || metrics.BidLevels > 0 || metrics.AskLevels > 0 {
			published = append(published, publishedMarket{name: string(market), metrics: metrics})
		}
	}
	sort.Slice(published, func(i, j int) bool {
		if published[i].metrics.ActiveOrders != published[j].metrics.ActiveOrders {
			return published[i].metrics.ActiveOrders > published[j].metrics.ActiveOrders
		}
		if published[i].metrics.BidLevels != published[j].metrics.BidLevels {
			return published[i].metrics.BidLevels > published[j].metrics.BidLevels
		}
		return published[i].metrics.AskLevels > published[j].metrics.AskLevels
	})
	const maxPublishedMarkets = 256
	if len(published) > maxPublishedMarkets {
		published = published[:maxPublishedMarkets]
	}
	for _, market := range published {
		snapshot.Markets[market.name] = market.metrics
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
	snapshot.PersistenceShards = len(runtime.outboxes)
	for _, persistedOutbox := range runtime.outboxes {
		last, lastErr := persistedOutbox.LastIndex()
		if lastErr == nil && last > persistedOutbox.Cursor() {
			snapshot.OutboxBacklog += int64(last - persistedOutbox.Cursor())
		}
	}
	for _, dispatcher := range runtime.dispatchers {
		stats := dispatcher.Stats()
		snapshot.KafkaPublishedTrades += stats.PublishedTrades
		snapshot.KafkaDispatchRetries += stats.PublishRetries
		snapshot.KafkaCursorLag += int64(stats.CursorLag)
	}
	if runtime.shardedSnapshot != nil {
		snapshot.SnapshotLastDuration = runtime.shardedSnapshot.lastDuration.Load()
		snapshot.SnapshotWALIndex = runtime.shardedSnapshot.lastWALIndex.Load()
	}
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
	snapshot.AccountDurableIndex = stats.DurableIndex
	snapshot.AccountProjectionIndex = stats.ProjectionIndex
	snapshot.AccountProjectionLag = stats.ProjectionLag
	snapshot.AccountProjectionLagSeconds = stats.ProjectionLagSeconds
	snapshot.AccountSnapshotIndex = stats.SnapshotIndex
	snapshot.AccountUnifiedCommandIndex = stats.UnifiedCommandIndex
	snapshot.AccountProjectionErrors = stats.ProjectionErrors
}
