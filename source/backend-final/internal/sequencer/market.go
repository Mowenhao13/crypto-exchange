package sequencer

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/command"
)

type Result struct {
	Index  uint64
	Trades []engine.TradeEvent
}

type applyRequest struct {
	index       uint64
	transaction command.Transaction
	request     submitRequest
	advanceOnly bool
}

// Market is the single-writer execution group for one market.
type Market struct {
	name    string
	book    *engine.Orderbook
	gate    *sync.Mutex
	applier TransactionApplier
	onFatal func(error)

	applyCh chan applyRequest
	done    chan struct{}
	closeMu sync.Once

	lastApplied uint64
}

func newMarket(
	name string,
	book *engine.Orderbook,
	initialIndex uint64,
	applyQueueSize int,
	applier TransactionApplier,
) *Market {
	market := &Market{
		name:        name,
		book:        book,
		gate:        &sync.Mutex{},
		applier:     applier,
		applyCh:     make(chan applyRequest, applyQueueSize),
		done:        make(chan struct{}),
		lastApplied: initialIndex,
	}
	return market
}

func (m *Market) start() {
	go m.run()
}

func (m *Market) Name() string {
	return m.name
}

func (m *Market) Book() *engine.Orderbook {
	return m.book
}

func (m *Market) Gate() *sync.Mutex {
	return m.gate
}

// LastIndex returns the command WAL index applied to this market.
func (m *Market) LastIndex() (uint64, error) {
	return atomic.LoadUint64(&m.lastApplied), nil
}

// begin enqueues one durable command. The market worker owns completion and
// writes directly to the caller's response channel.
func (m *Market) begin(
	index uint64,
	tx command.Transaction,
	request submitRequest,
) error {
	select {
	case m.applyCh <- applyRequest{index: index, transaction: tx, request: request}:
		return nil
	case <-m.done:
		return fmt.Errorf("sequencer: market %s is closed", m.name)
	}
}

// advance enqueues a no-op barrier so a market with no commands in a batch still
// records the global WAL index after all earlier market work is applied.
func (m *Market) advance(index uint64) error {
	select {
	case m.applyCh <- applyRequest{index: index, advanceOnly: true}:
		return nil
	case <-m.done:
		return fmt.Errorf("sequencer: market %s is closed", m.name)
	}
}

func (m *Market) run() {
	defer close(m.done)
	for request := range m.applyCh {
		m.gate.Lock()
		if request.advanceOnly {
			if request.index > atomic.LoadUint64(&m.lastApplied) {
				atomic.StoreUint64(&m.lastApplied, request.index)
			}
			m.gate.Unlock()
			continue
		}

		result := Result{Index: request.index}
		var trades []engine.TradeEvent
		var err error
		if m.applier != nil {
			if prepareErr := m.applier.Prepare(
				context.Background(),
				request.index,
				request.transaction,
			); prepareErr != nil {
				err = prepareErr
				if !IsTransactionDomainError(prepareErr) && m.onFatal != nil {
					m.onFatal(prepareErr)
				}
			} else {
				trades, err = applyCommand(m.book, request.transaction.Command)
				if finalizeErr := m.applier.Finalize(
					context.Background(),
					request.index,
					request.transaction,
					trades,
					err,
				); finalizeErr != nil {
					err = finalizeErr
					if !IsTransactionDomainError(finalizeErr) && m.onFatal != nil {
						m.onFatal(finalizeErr)
					}
				}
			}
		} else {
			trades, err = applyCommand(m.book, request.transaction.Command)
		}
		result.Trades = trades
		atomic.StoreUint64(&m.lastApplied, request.index)
		m.gate.Unlock()
		request.request.finish(result, err)
	}
}

func (m *Market) close() error {
	m.closeMu.Do(func() {
		close(m.applyCh)
	})
	<-m.done
	return nil
}

func applyCommand(book *engine.Orderbook, cmd command.Command) ([]engine.TradeEvent, error) {
	if err := cmd.ValidateMarketRules(book.MarketRules()); err != nil {
		return nil, err
	}
	switch cmd.Kind {
	case command.KindPlaceLimit:
		return book.PlaceLimitOrderSpec(cmd.Price, cmd.OrderSpec())
	case command.KindPlaceMarket:
		return book.PlaceMarketOrderSpec(cmd.OrderSpec())
	case command.KindCancel:
		return nil, book.CancelOrderByIDAt(cmd.OrderID, cmd.Timestamp)
	case command.KindMove:
		return book.MoveOrderByIDAt(cmd.OrderID, cmd.Price, cmd.Size, cmd.Timestamp)
	default:
		return nil, fmt.Errorf("sequencer: unknown command kind %d", cmd.Kind)
	}
}
