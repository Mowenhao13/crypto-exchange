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

type matchOutcome struct {
	trades          []engine.TradeEvent
	orderOpen       bool
	orderStateKnown bool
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

	applyQueue *marketApplyQueue
	inline     bool
	done       chan struct{}
	closeMu    sync.Once

	lastApplied uint64
}

func newMarket(
	name string,
	book *engine.Orderbook,
	initialIndex uint64,
	applyQueueSize int,
	inline bool,
	applier TransactionApplier,
) *Market {
	market := &Market{
		name:        name,
		book:        book,
		gate:        &sync.Mutex{},
		applier:     applier,
		inline:      inline,
		done:        make(chan struct{}),
		lastApplied: initialIndex,
	}
	if !inline {
		market.applyQueue = newMarketApplyQueue(applyQueueSize)
	}
	return market
}

func (m *Market) start() {
	if m.inline {
		return
	}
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
// writes directly to the caller's response channel. In inline mode the fixed
// WAL executor invokes the same single-writer path directly.
func (m *Market) begin(
	index uint64,
	tx command.Transaction,
	request submitRequest,
) error {
	if m.inline {
		m.execute(&applyRequest{index: index, transaction: tx, request: request})
		return nil
	}
	apply := m.applyQueue.acquire()
	apply.index = index
	apply.transaction = tx
	apply.request = request
	if !m.applyQueue.push(apply) {
		return fmt.Errorf("sequencer: market %s is closed", m.name)
	}
	return nil
}

// advance records a no-op barrier so a market with no commands in a batch still
// advances the global WAL index after all earlier market work is applied.
func (m *Market) advance(index uint64) error {
	if m.inline {
		m.gate.Lock()
		if index > atomic.LoadUint64(&m.lastApplied) {
			atomic.StoreUint64(&m.lastApplied, index)
		}
		m.gate.Unlock()
		return nil
	}
	apply := m.applyQueue.acquire()
	apply.index = index
	apply.advanceOnly = true
	if !m.applyQueue.push(apply) {
		return fmt.Errorf("sequencer: market %s is closed", m.name)
	}
	return nil
}

func (m *Market) run() {
	defer close(m.done)
	for {
		request, ok := m.applyQueue.pop()
		if !ok {
			return
		}
		m.execute(request)
		m.applyQueue.release(request)
	}
}

// executeMatch performs only orderbook matching. It is used by the sharded
// executor after account Prepare has run in global WAL order; account Finalize
// is handled by the ordered finalizer.
func (m *Market) executeMatch(request *applyRequest) (matchOutcome, error) {
	m.gate.Lock()
	trades, err := applyCommand(m.book, request.transaction.Command)
	cmd := request.transaction.Command
	_, orderOpen := m.book.OpenOrder(cmd.OrderID)
	if request.index > atomic.LoadUint64(&m.lastApplied) {
		atomic.StoreUint64(&m.lastApplied, request.index)
	}
	m.gate.Unlock()
	return matchOutcome{
		trades:          trades,
		orderOpen:       orderOpen,
		orderStateKnown: cmd.OrderID != 0,
	}, err
}

func (m *Market) execute(request *applyRequest) {
	m.gate.Lock()
	defer m.gate.Unlock()
	if request.advanceOnly {
		if request.index > atomic.LoadUint64(&m.lastApplied) {
			atomic.StoreUint64(&m.lastApplied, request.index)
		}
		return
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
	request.request.finish(result, err)
}

func (m *Market) close() error {
	if m.inline {
		return nil
	}
	m.closeMu.Do(func() {
		m.applyQueue.close()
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
