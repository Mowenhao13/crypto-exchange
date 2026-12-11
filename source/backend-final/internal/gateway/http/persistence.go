package httpapi

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/eventstream"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/marketdata"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/marketmodel"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/messaging/kafka"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/command"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/ingest"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/outbox"
	snapshotstore "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/snapshot"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/wal"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/privatedata"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/sequencer"
	"github.com/sirupsen/logrus"
)

const (
	defaultOrderPoolCapacity = 65_536
	defaultSnapshotPeriod    = time.Hour
)

type exchangeRuntime struct {
	journal         *command.Journal
	sequencer       *sequencer.Sequencer
	ingest          *ingest.Server
	outboxes        map[string]*outbox.Outbox
	snapshots       map[Market]*snapshotstore.Store
	dispatchers     []*kafka.Dispatcher
	shards          []*shardRuntime
	shardedSnapshot *shardedSnapshotter
	marketData      *marketdata.Aggregator
	tradeProjection *tradeProjectionTracker

	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func runTradeDispatcher(ctx context.Context, market Market, dispatcher *kafka.Dispatcher) {
	for {
		err := dispatcher.Run(ctx)
		if errors.Is(err, context.Canceled) || ctx.Err() != nil {
			return
		}
		logrus.WithError(err).WithField("market", market).Error("Kafka trade dispatcher stopped")
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

func (r *exchangeRuntime) startIngest(dataDir string, appender ingest.Appender) error {
	socketPath, enabled, err := ingestSocketPath(dataDir)
	if err != nil {
		return err
	}
	if !enabled {
		return nil
	}
	server, err := ingest.NewServer(socketPath, appender)
	if err != nil {
		return err
	}
	r.ingest = server
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		if err := server.Serve(); err != nil {
			logrus.WithError(err).Error("UDS command collector stopped")
		}
	}()
	return nil
}

func runMarketDataConsumer(
	ctx context.Context,
	market Market,
	queue *eventstream.Queue[engine.Event],
	aggregator *marketdata.Aggregator,
) {
	for {
		event, ok := queue.Next(ctx)
		if !ok {
			return
		}
		if _, err := aggregator.Apply(event); err != nil {
			logrus.WithError(err).WithField("market", market).Error("apply market-data event")
		}
	}
}

func runPrivateDataConsumer(
	ctx context.Context,
	queue *eventstream.Queue[engine.Event],
	projector *privatedata.Projector,
) {
	for {
		event, ok := queue.Next(ctx)
		if !ok {
			return
		}
		if projector == nil {
			continue
		}
		projector.Apply(event)
	}
}

func runTrackedPrivateDataConsumer(
	ctx context.Context,
	queue *eventstream.Queue[engine.Event],
	projector *privatedata.Projector,
	tracker *tradeProjectionTracker,
) {
	for {
		event, ok := queue.Next(ctx)
		if !ok {
			return
		}
		if projector != nil {
			projector.Apply(event)
		}
		tracker.Mark(event)
	}
}

func runOutboxConsumer(
	ctx context.Context,
	scope string,
	queue *eventstream.Queue[engine.Event],
	marketOutbox *outbox.Outbox,
) {
	batchSize := 256
	if value := strings.TrimSpace(os.Getenv("EXCHANGE_OUTBOX_WRITE_BATCH_SIZE")); value != "" {
		if parsed, err := strconv.Atoi(value); err == nil && parsed > 0 {
			batchSize = parsed
		} else {
			logrus.WithField("value", value).Error("invalid EXCHANGE_OUTBOX_WRITE_BATCH_SIZE; using 256")
		}
	}
	batch := make([]engine.Event, 0, batchSize)
	defer clear(batch)
	for {
		event, ok := queue.Next(ctx)
		if !ok {
			return
		}
		batch = batch[:0]
		if event.Kind == engine.EventKindTrade {
			batch = append(batch, event)
		}
		for len(batch) < batchSize {
			next, ok := queue.TryNext()
			if !ok {
				break
			}
			if next.Kind == engine.EventKindTrade {
				batch = append(batch, next)
			}
		}
		if len(batch) == 0 {
			continue
		}
		for {
			if _, err := marketOutbox.AppendBatch(batch); err == nil {
				break
			} else {
				logrus.WithError(err).WithField("scope", scope).Error("persist matching events")
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(100 * time.Millisecond):
			}
		}
		clear(batch)
	}
}

func observeOutboxTradeIDs(orderIDs *engine.OrderIDSequencer, source *outbox.Outbox) error {
	var after uint64
	for {
		records, err := source.ReadAfter(after, 1_024)
		if err != nil {
			return err
		}
		if len(records) == 0 {
			return nil
		}
		for _, record := range records {
			if record.Event.Kind != engine.EventKindTrade || record.Event.Trade.TradeID == 0 {
				continue
			}
			if err := orderIDs.Observe(engine.OrderID(record.Event.Trade.TradeID)); err != nil {
				return fmt.Errorf("outbox index %d: %w", record.Index, err)
			}
		}
		after = records[len(records)-1].Index
	}
}

func (r *exchangeRuntime) close() error {
	if r == nil {
		return nil
	}
	var result error
	if r.ingest != nil {
		if err := r.ingest.Close(); err != nil {
			result = err
		}
	}
	if r.cancel != nil {
		r.cancel()
	}
	r.wg.Wait()
	if r.sequencer != nil {
		if err := r.sequencer.Close(); err != nil && result == nil {
			result = err
		}
	} else if r.journal != nil {
		if err := r.journal.Close(); err != nil && result == nil {
			result = err
		}
	}
	for _, marketOutbox := range r.outboxes {
		if err := marketOutbox.Close(); err != nil && result == nil {
			result = err
		}
	}
	for _, store := range r.snapshots {
		if err := store.Close(); err != nil && result == nil {
			result = err
		}
	}
	return result
}

func bookMapByName(books map[Market]*engine.Orderbook) map[string]*engine.Orderbook {
	result := make(map[string]*engine.Orderbook, len(books))
	for market, book := range books {
		result[string(market)] = book
	}
	return result
}

func rebuildOrderIndexes(books map[Market]*engine.Orderbook) *orderIndex {
	index := newOrderIndex()
	for market, book := range books {
		for _, level := range append(book.Asks(), book.Bids()...) {
			for _, order := range level.Orders {
				index.Add(order.ID, order.UserID, market)
			}
		}
	}
	return index
}

func exchangeDataDir() string {
	if value := os.Getenv("EXCHANGE_DATA_DIR"); value != "" {
		return value
	}
	return "data"
}

func ingestSocketPath(dataDir string) (string, bool, error) {
	value := os.Getenv("EXCHANGE_INGEST_SOCKET")
	switch value {
	case "off", "disabled":
		return "", false, nil
	case "":
		return filepath.Join(dataDir, "ingest.sock"), true, nil
	default:
		return value, true, nil
	}
}

func snapshotInterval() (time.Duration, error) {
	value := os.Getenv("EXCHANGE_SNAPSHOT_INTERVAL")
	if value == "" {
		return defaultSnapshotPeriod, nil
	}
	interval, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("gateway: parse EXCHANGE_SNAPSHOT_INTERVAL: %w", err)
	}
	if interval <= 0 {
		return 0, fmt.Errorf("gateway: EXCHANGE_SNAPSHOT_INTERVAL must be positive")
	}
	return interval, nil
}

func shadowSnapshotConfig(dataDir string) (bool, string, error) {
	value := strings.TrimSpace(os.Getenv("EXCHANGE_SHADOW_SNAPSHOT"))
	if value == "" {
		return false, "", nil
	}
	enabled, err := strconv.ParseBool(value)
	if err != nil {
		return false, "", fmt.Errorf("gateway: parse EXCHANGE_SHADOW_SNAPSHOT: %w", err)
	}
	path := strings.TrimSpace(os.Getenv("EXCHANGE_SHADOW_SNAPSHOT_PATH"))
	if path == "" {
		path = filepath.Join(dataDir, "snapshots", "exchange.bundle")
	}
	return enabled, path, nil
}

func exchangeWALOptions() (wal.Options, error) {
	value := os.Getenv("EXCHANGE_WAL_SEGMENT_BYTES")
	if value == "" {
		return wal.Options{}, nil
	}
	size, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return wal.Options{}, fmt.Errorf("gateway: parse EXCHANGE_WAL_SEGMENT_BYTES: %w", err)
	}
	if size <= 0 {
		return wal.Options{}, fmt.Errorf("gateway: EXCHANGE_WAL_SEGMENT_BYTES must be positive")
	}
	return wal.Options{MaxSegmentBytes: size}, nil
}

func exchangeOrderPoolCapacity() (int, error) {
	value := os.Getenv("EXCHANGE_ORDER_POOL_CAPACITY")
	if value == "" {
		return defaultOrderPoolCapacity, nil
	}
	capacity, err := strconv.Atoi(value)
	if err != nil {
		return 0, fmt.Errorf("gateway: parse EXCHANGE_ORDER_POOL_CAPACITY: %w", err)
	}
	if capacity < 0 {
		return 0, fmt.Errorf("gateway: EXCHANGE_ORDER_POOL_CAPACITY must not be negative")
	}
	return capacity, nil
}

func exchangeMarkets() ([]Market, error) {
	value := strings.TrimSpace(os.Getenv("EXCHANGE_MARKETS"))
	if value == "" {
		if path := strings.TrimSpace(os.Getenv("EXCHANGE_MARKETS_FILE")); path != "" {
			contents, err := os.ReadFile(path)
			if err != nil {
				return nil, fmt.Errorf("gateway: read EXCHANGE_MARKETS_FILE: %w", err)
			}
			lines := strings.Split(string(contents), "\n")
			filtered := make([]string, 0, len(lines))
			for _, line := range lines {
				line = strings.TrimSpace(line)
				if line == "" || strings.HasPrefix(line, "#") {
					continue
				}
				filtered = append(filtered, line)
			}
			value = strings.Join(filtered, ",")
		}
	}
	if value == "" {
		return []Market{MarketETH, MarketBTC}, nil
	}
	parts := strings.Split(value, ",")
	markets := make([]Market, 0, len(parts))
	seen := make(map[string]struct{}, len(parts))
	for _, part := range parts {
		name := strings.ToUpper(strings.TrimSpace(part))
		if name == "" {
			continue
		}
		if _, err := marketmodel.ParseName(name); err != nil {
			return nil, fmt.Errorf("gateway: invalid EXCHANGE_MARKETS entry %q: %w", part, err)
		}
		if _, ok := seen[name]; ok {
			continue
		}
		seen[name] = struct{}{}
		markets = append(markets, Market(name))
	}
	if len(markets) == 0 {
		return nil, fmt.Errorf("gateway: EXCHANGE_MARKETS must contain at least one market")
	}
	return markets, nil
}

func sequencerHTTPStatus(err error) int {
	switch {
	case errors.Is(err, sequencer.ErrOverloaded):
		return http.StatusTooManyRequests
	case errors.Is(err, engine.ErrOrderPoolExhausted):
		return http.StatusTooManyRequests
	case errors.Is(err, sequencer.ErrClosed), errors.Is(err, sequencer.ErrUnavailable):
		return http.StatusServiceUnavailable
	case errors.Is(err, context.DeadlineExceeded):
		return http.StatusGatewayTimeout
	case account.IsDomainError(err):
		return accountHTTPStatus(err)
	default:
		return http.StatusBadRequest
	}
}

// Append implements the UDS command ingress contract.
func (ex *Exchange) Append(ctx context.Context, payload []byte) (uint64, error) {
	cmd, err := command.Decode(payload)
	if err != nil {
		return 0, err
	}
	if ex.runtime == nil || ex.runtime.sequencer == nil {
		return 0, fmt.Errorf("gateway: matching sequencer unavailable")
	}
	if cmd.Kind == command.KindMove {
		return 0, fmt.Errorf("gateway: move ingress requires balance amendment support")
	}

	if cmd.Kind == command.KindCancel {
		return ex.appendCancel(ctx, cmd)
	}
	book, ok := ex.orderbooks[Market(cmd.Market)]
	if !ok {
		return 0, fmt.Errorf("gateway: market not found")
	}
	orderType := LimitOrder
	if cmd.Kind == command.KindPlaceMarket {
		orderType = MarketOrder
	}
	plan, err := prepareOrderReservation(
		Market(cmd.Market),
		orderType,
		cmd.Price,
		cmd.OrderSpec(),
		book,
	)
	if err != nil {
		return 0, err
	}
	if err := ex.ensureAssetsCached(
		ctx,
		plan.userID,
		plan.baseCurrency,
		plan.quoteCurrency,
	); err != nil {
		return 0, err
	}
	transaction := command.Transaction{Command: cmd}
	if plan.amount > 0 {
		transaction.Reservation = &command.ReservationEffect{
			OrderID:       plan.orderID,
			ReservationID: plan.reservationID,
			UserID:        plan.userID,
			Currency:      plan.currency,
			Amount:        int64(plan.amount),
			CreatedAt:     time.Now().UnixMilli(),
		}
	}
	results, err := ex.runtime.sequencer.SubmitTransactions(
		ctx,
		[]command.Transaction{transaction},
	)
	if err != nil {
		return 0, err
	}
	if len(results) != 1 {
		return 0, fmt.Errorf("gateway: missing sequencer result")
	}
	result := results[0].Result
	if results[0].Err != nil {
		return result.Index, results[0].Err
	}
	if cmd.Kind == command.KindPlaceLimit {
		if _, open := book.OpenOrder(cmd.OrderID); open {
			ex.orderIndex.Add(cmd.OrderID, cmd.UserID, Market(cmd.Market))
		}
	}
	if err := ex.handleMatches(ctx, Market(cmd.Market), result.Trades); err != nil {
		return result.Index, err
	}
	return result.Index, nil
}

func (ex *Exchange) appendCancel(ctx context.Context, cmd command.Command) (uint64, error) {
	market, ownerID, ok := ex.orderMarket(cmd.OrderID)
	if !ok {
		return 0, fmt.Errorf("gateway: order not found")
	}
	if cmd.UserID != 0 && cmd.UserID != ownerID {
		return 0, fmt.Errorf("gateway: order does not belong to user")
	}
	cmd.Market = string(market)
	cmd.UserID = ownerID
	results, err := ex.runtime.sequencer.SubmitTransactions(
		ctx,
		[]command.Transaction{{Command: cmd}},
	)
	if err != nil {
		return 0, err
	}
	if len(results) != 1 {
		return 0, fmt.Errorf("gateway: missing sequencer result")
	}
	if results[0].Err != nil {
		return results[0].Result.Index, results[0].Err
	}
	ex.orderIndex.Remove(cmd.OrderID, ownerID)
	return results[0].Result.Index, nil
}
