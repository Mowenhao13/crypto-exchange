package sequencer

import (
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
	index    uint64
	command  command.Command
	response chan applyResponse
}

type applyResponse struct {
	result Result
	err    error
}

// Market is the single-writer execution group for one market.
type Market struct {
	name string
	book *engine.Orderbook
	gate *sync.Mutex

	applyCh chan applyRequest
	done    chan struct{}

	lastApplied uint64
}

func newMarket(name string, book *engine.Orderbook, initialIndex uint64) *Market {
	market := &Market{
		name:        name,
		book:        book,
		gate:        &sync.Mutex{},
		applyCh:     make(chan applyRequest, 1024),
		done:        make(chan struct{}),
		lastApplied: initialIndex,
	}
	go market.run()
	return market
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

func (m *Market) submit(index uint64, cmd command.Command) (Result, error) {
	response, err := m.begin(index, cmd)
	if err != nil {
		return Result{}, err
	}
	applied := <-response
	return applied.result, applied.err
}

func (m *Market) begin(index uint64, cmd command.Command) (<-chan applyResponse, error) {
	response := make(chan applyResponse, 1)
	select {
	case m.applyCh <- applyRequest{index: index, command: cmd, response: response}:
	case <-m.done:
		return nil, fmt.Errorf("sequencer: market %s is closed", m.name)
	}
	return response, nil
}

func (m *Market) advance(index uint64) {
	m.gate.Lock()
	defer m.gate.Unlock()
	if index > atomic.LoadUint64(&m.lastApplied) {
		atomic.StoreUint64(&m.lastApplied, index)
	}
}

func (m *Market) run() {
	defer close(m.done)
	for request := range m.applyCh {
		m.gate.Lock()
		result := Result{Index: request.index}
		trades, err := applyCommand(m.book, request.command)
		result.Trades = trades
		atomic.StoreUint64(&m.lastApplied, request.index)
		m.gate.Unlock()
		request.response <- applyResponse{result: result, err: err}
	}
}

func (m *Market) close() {
	close(m.applyCh)
	<-m.done
}

func applyCommand(book *engine.Orderbook, cmd command.Command) ([]engine.TradeEvent, error) {
	order := engine.NewOrderWithID(cmd.OrderID, cmd.UserID, cmd.Size, cmd.Bid, cmd.Timestamp)
	switch cmd.Kind {
	case command.KindPlaceLimit:
		return book.PlaceLimitOrder(cmd.Price, order)
	case command.KindPlaceMarket:
		return book.PlaceMarketOrder(order)
	case command.KindCancel:
		return nil, book.CancelOrderByID(cmd.OrderID)
	default:
		return nil, fmt.Errorf("sequencer: unknown command kind %d", cmd.Kind)
	}
}
