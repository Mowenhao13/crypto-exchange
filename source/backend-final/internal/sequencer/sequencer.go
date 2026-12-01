package sequencer

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/command"
)

const (
	defaultMaxBatch = 128
	defaultMaxDelay = 2 * time.Millisecond
)

var (
	ErrClosed             = errors.New("sequencer: closed")
	ErrInvalidTimestamp   = errors.New("sequencer: invalid accepted timestamp")
	ErrTimestampExhausted = errors.New("sequencer: accepted timestamp exhausted")
)

type Options struct {
	MaxBatch       int
	MaxDelay       time.Duration
	InitialIndexes map[string]uint64
	Now            func() time.Time // accepted-time source; tests may inject a clock
}

func (o Options) normalized() Options {
	if o.MaxBatch <= 0 {
		o.MaxBatch = defaultMaxBatch
	}
	if o.MaxDelay <= 0 {
		o.MaxDelay = defaultMaxDelay
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	return o
}

type submitRequest struct {
	ctx      context.Context
	command  command.Command
	response chan submitResponse
}

type submitResponse struct {
	result Result
	err    error
}

type sequenceRequest struct {
	close  bool
	submit submitRequest
}

type pendingApply struct {
	request  submitRequest
	index    uint64
	response <-chan applyResponse
}

// Sequencer is the single command collector. It orders WAL append before
// market application and dispatches committed commands to independent market
// workers.
type Sequencer struct {
	journal *command.Journal
	options Options
	markets map[string]*Market

	stateMu  sync.RWMutex
	closed   bool
	closeErr error

	requests chan sequenceRequest
	done     chan struct{}

	lastAcceptedTimestamp int64
}

func New(journal *command.Journal, books map[string]*engine.Orderbook, options Options) (*Sequencer, error) {
	if journal == nil {
		return nil, fmt.Errorf("sequencer: journal must not be nil")
	}
	if len(books) == 0 {
		return nil, fmt.Errorf("sequencer: at least one market is required")
	}
	options = options.normalized()
	for name, book := range books {
		if name == "" || book == nil {
			return nil, fmt.Errorf("sequencer: invalid market %q", name)
		}
	}
	markets := make(map[string]*Market, len(books))
	for name, book := range books {
		markets[name] = newMarket(name, book, options.InitialIndexes[name])
	}
	sequencer := &Sequencer{
		journal:  journal,
		options:  options,
		markets:  markets,
		requests: make(chan sequenceRequest, options.MaxBatch*4),
		done:     make(chan struct{}),
	}
	go sequencer.run()
	return sequencer, nil
}

func (s *Sequencer) Submit(ctx context.Context, cmd command.Command) (Result, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := cmd.ValidateIngress(); err != nil {
		return Result{}, err
	}
	if _, ok := s.markets[cmd.Market]; !ok {
		return Result{}, fmt.Errorf("sequencer: unknown market %q", cmd.Market)
	}
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}

	request := submitRequest{
		ctx:      ctx,
		command:  cmd,
		response: make(chan submitResponse, 1),
	}
	s.stateMu.RLock()
	if s.closed {
		s.stateMu.RUnlock()
		return Result{}, ErrClosed
	}
	select {
	case s.requests <- sequenceRequest{submit: request}:
		s.stateMu.RUnlock()
	case <-ctx.Done():
		s.stateMu.RUnlock()
		return Result{}, ctx.Err()
	case <-s.done:
		s.stateMu.RUnlock()
		return Result{}, ErrClosed
	}

	response := <-request.response
	return response.result, response.err
}

// Append accepts command-encoded bytes from the UDS collector.
func (s *Sequencer) Append(ctx context.Context, payload []byte) (uint64, error) {
	cmd, err := command.DecodeIngress(payload)
	if err != nil {
		return 0, err
	}
	result, err := s.Submit(ctx, cmd)
	return result.Index, err
}

func (s *Sequencer) Market(name string) (*Market, bool) {
	market, ok := s.markets[name]
	return market, ok
}

func (s *Sequencer) Close() error {
	s.stateMu.Lock()
	if !s.closed {
		s.closed = true
		s.requests <- sequenceRequest{close: true}
	}
	s.stateMu.Unlock()
	<-s.done
	return s.closeErr
}

func (s *Sequencer) run() {
	defer close(s.done)

	for {
		first := <-s.requests
		if first.close {
			s.closeMarkets()
			return
		}
		batch := []submitRequest{first.submit}
		closeAfterBatch := s.collect(&batch)
		s.commit(batch)
		if closeAfterBatch {
			s.closeMarkets()
			return
		}
	}
}

func (s *Sequencer) collect(batch *[]submitRequest) bool {
	timer := time.NewTimer(s.options.MaxDelay)
	defer timer.Stop()

	for len(*batch) < s.options.MaxBatch {
		select {
		case request := <-s.requests:
			if request.close {
				return true
			}
			*batch = append(*batch, request.submit)
		case <-timer.C:
			return false
		}
	}
	return false
}

func (s *Sequencer) commit(batch []submitRequest) {
	active := batch[:0]
	commands := make([]command.Command, 0, len(batch))
	for _, request := range batch {
		if err := request.ctx.Err(); err != nil {
			request.response <- submitResponse{err: err}
			continue
		}
		timestamp, err := s.nextAcceptedTimestamp()
		if err != nil {
			request.response <- submitResponse{err: err}
			continue
		}
		request.command.Timestamp = timestamp
		active = append(active, request)
		commands = append(commands, request.command)
	}
	if len(active) == 0 {
		return
	}

	indexes, err := s.journal.AppendBatch(commands)
	if err != nil {
		for _, request := range active {
			request.response <- submitResponse{err: err}
		}
		return
	}
	if len(indexes) != len(active) {
		err = errors.New("sequencer: WAL index count mismatch")
		for _, request := range active {
			request.response <- submitResponse{err: err}
		}
		return
	}

	pending := make([]pendingApply, 0, len(active))
	for i, request := range active {
		market := s.markets[request.command.Market]
		response, dispatchErr := market.begin(indexes[i], request.command)
		if dispatchErr != nil {
			request.response <- submitResponse{
				result: Result{Index: indexes[i]},
				err:    dispatchErr,
			}
			continue
		}
		pending = append(pending, pendingApply{
			request:  request,
			index:    indexes[i],
			response: response,
		})
	}

	responses := make([]submitResponse, len(pending))
	for i, apply := range pending {
		response := <-apply.response
		responses[i] = submitResponse{
			result: response.result,
			err:    response.err,
		}
	}
	maxIndex := indexes[len(indexes)-1]
	for _, market := range s.markets {
		market.advance(maxIndex)
	}
	for i, apply := range pending {
		apply.request.response <- responses[i]
	}
}

func (s *Sequencer) nextAcceptedTimestamp() (int64, error) {
	timestamp := s.options.Now().UnixNano()
	if timestamp <= 0 {
		return 0, fmt.Errorf("%w: now=%d", ErrInvalidTimestamp, timestamp)
	}
	if timestamp <= s.lastAcceptedTimestamp {
		if s.lastAcceptedTimestamp == math.MaxInt64 {
			return 0, ErrTimestampExhausted
		}
		timestamp = s.lastAcceptedTimestamp + 1
	}
	s.lastAcceptedTimestamp = timestamp
	return timestamp, nil
}

func (s *Sequencer) closeMarkets() {
	for _, market := range s.markets {
		market.close()
	}
	s.closeErr = s.journal.Close()
}
