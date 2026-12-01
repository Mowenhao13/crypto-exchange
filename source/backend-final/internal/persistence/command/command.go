package command

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/wal"
)

const commandVersion uint8 = 1

var (
	ErrInvalidCommand  = errors.New("command: invalid command")
	ErrInvalidEncoding = errors.New("command: invalid encoding")
)

type Kind uint8

const (
	KindPlaceLimit Kind = iota + 1
	KindPlaceMarket
	KindCancel
)

func (k Kind) String() string {
	switch k {
	case KindPlaceLimit:
		return "PLACE_LIMIT"
	case KindPlaceMarket:
		return "PLACE_MARKET"
	case KindCancel:
		return "CANCEL"
	default:
		return "UNKNOWN"
	}
}

// Command is the durable input to the matching state machine.
type Command struct {
	Kind      Kind
	Market    string
	OrderID   engine.OrderID
	UserID    int64
	Size      float64
	Price     float64
	Bid       bool
	Timestamp int64
}

// Journal stores commands before they are applied to the in-memory orderbook.
type Journal struct {
	log *wal.Log
}

func Open(dir string, options wal.Options) (*Journal, error) {
	log, err := wal.Open(dir, options)
	if err != nil {
		return nil, err
	}
	return &Journal{log: log}, nil
}

func (j *Journal) Append(cmd Command) (uint64, error) {
	payload, err := Encode(cmd)
	if err != nil {
		return 0, err
	}
	return j.log.Append(payload)
}

func (j *Journal) AppendBatch(commands []Command) ([]uint64, error) {
	payloads := make([][]byte, len(commands))
	for i, cmd := range commands {
		payload, err := Encode(cmd)
		if err != nil {
			return nil, err
		}
		payloads[i] = payload
	}
	return j.log.AppendBatch(payloads)
}

func (j *Journal) Replay(fn func(index uint64, cmd Command) error) error {
	return j.ReplayFrom(0, fn)
}

func (j *Journal) ReplayFrom(start uint64, fn func(index uint64, cmd Command) error) error {
	return j.log.IterateFrom(start, func(record wal.Record) error {
		cmd, err := Decode(record.Data)
		if err != nil {
			return fmt.Errorf("command: decode WAL index %d: %w", record.Index, err)
		}
		return fn(record.Index, cmd)
	})
}

// ReplayOrderbooks applies commands to the matching orderbook for each market.
// Callers must provide empty orderbooks when recovering from an empty snapshot.
func (j *Journal) ReplayOrderbooks(books map[string]*engine.Orderbook) error {
	return j.ReplayOrderbooksFrom(0, books)
}

func (j *Journal) ReplayOrderbooksFrom(start uint64, books map[string]*engine.Orderbook) error {
	return j.ReplayFrom(start, func(index uint64, cmd Command) error {
		book, ok := books[cmd.Market]
		if !ok || book == nil {
			return fmt.Errorf("command: no orderbook for market %q at WAL index %d", cmd.Market, index)
		}

		order := engine.NewOrderWithID(cmd.OrderID, cmd.UserID, cmd.Size, cmd.Bid, cmd.Timestamp)
		var err error
		switch cmd.Kind {
		case KindPlaceLimit:
			_, err = book.PlaceLimitOrder(cmd.Price, order)
		case KindPlaceMarket:
			_, err = book.PlaceMarketOrder(order)
		case KindCancel:
			err = book.CancelOrderByID(cmd.OrderID)
		default:
			err = fmt.Errorf("unknown command kind %d", cmd.Kind)
		}
		if err != nil {
			return fmt.Errorf("command: replay WAL index %d (%s): %w", index, cmd.Kind, err)
		}
		return nil
	})
}

// ReplayMarketFrom applies one market's commands and reports deterministic
// matching rejections through onResult. A nil callback treats a matching error
// as fatal.
func (j *Journal) ReplayMarketFrom(
	start uint64,
	market string,
	book *engine.Orderbook,
	onResult func(index uint64, cmd Command, applyErr error) error,
) error {
	if book == nil {
		return fmt.Errorf("command: orderbook must not be nil")
	}
	return j.ReplayFrom(start, func(index uint64, cmd Command) error {
		if cmd.Market != market {
			return nil
		}
		order := engine.NewOrderWithID(cmd.OrderID, cmd.UserID, cmd.Size, cmd.Bid, cmd.Timestamp)
		var applyErr error
		switch cmd.Kind {
		case KindPlaceLimit:
			_, applyErr = book.PlaceLimitOrder(cmd.Price, order)
		case KindPlaceMarket:
			_, applyErr = book.PlaceMarketOrder(order)
		case KindCancel:
			applyErr = book.CancelOrderByID(cmd.OrderID)
		default:
			applyErr = fmt.Errorf("unknown command kind %d", cmd.Kind)
		}
		if applyErr != nil {
			applyErr = fmt.Errorf("command: replay WAL index %d (%s): %w", index, cmd.Kind, applyErr)
		}
		if onResult != nil {
			return onResult(index, cmd, applyErr)
		}
		return applyErr
	})
}

func (j *Journal) LastIndex() (uint64, error) {
	return j.log.LastIndex()
}

func (j *Journal) BaseIndex() (uint64, error) {
	return j.log.BaseIndex()
}

func (j *Journal) TruncateBefore(index uint64) error {
	return j.log.TruncateBefore(index)
}

func (j *Journal) Close() error {
	return j.log.Close()
}

func Encode(cmd Command) ([]byte, error) {
	if err := cmd.Validate(); err != nil {
		return nil, err
	}

	marketLen := len(cmd.Market)
	size := 1 + 1 + 2 + 8 + 8 + 8 + 8 + 1 + 8 + marketLen
	payload := make([]byte, size)
	payload[0] = commandVersion
	payload[1] = byte(cmd.Kind)
	binary.LittleEndian.PutUint16(payload[2:4], uint16(marketLen))
	binary.LittleEndian.PutUint64(payload[4:12], cmd.OrderID.Uint64())
	binary.LittleEndian.PutUint64(payload[12:20], uint64(cmd.UserID))
	binary.LittleEndian.PutUint64(payload[20:28], math.Float64bits(cmd.Size))
	binary.LittleEndian.PutUint64(payload[28:36], math.Float64bits(cmd.Price))
	if cmd.Bid {
		payload[36] = 1
	}
	binary.LittleEndian.PutUint64(payload[37:45], uint64(cmd.Timestamp))
	copy(payload[45:], cmd.Market)
	return payload, nil
}

func Decode(payload []byte) (Command, error) {
	const fixedSize = 45
	if len(payload) < fixedSize || payload[0] != commandVersion {
		return Command{}, ErrInvalidEncoding
	}
	marketLen := int(binary.LittleEndian.Uint16(payload[2:4]))
	if len(payload) != fixedSize+marketLen {
		return Command{}, ErrInvalidEncoding
	}

	cmd := Command{
		Kind:      Kind(payload[1]),
		Market:    string(payload[45:]),
		OrderID:   engine.OrderID(binary.LittleEndian.Uint64(payload[4:12])),
		UserID:    int64(binary.LittleEndian.Uint64(payload[12:20])),
		Size:      math.Float64frombits(binary.LittleEndian.Uint64(payload[20:28])),
		Price:     math.Float64frombits(binary.LittleEndian.Uint64(payload[28:36])),
		Bid:       payload[36] == 1,
		Timestamp: int64(binary.LittleEndian.Uint64(payload[37:45])),
	}
	if payload[36] > 1 {
		return Command{}, ErrInvalidEncoding
	}
	if err := cmd.Validate(); err != nil {
		return Command{}, fmt.Errorf("%w: %v", ErrInvalidEncoding, err)
	}
	return cmd, nil
}

func (c Command) Validate() error {
	if c.Market == "" {
		return fmt.Errorf("%w: market is empty", ErrInvalidCommand)
	}
	if len(c.Market) > math.MaxUint16 {
		return fmt.Errorf("%w: market is too long", ErrInvalidCommand)
	}
	if c.OrderID == 0 {
		return fmt.Errorf("%w: order ID must be positive", ErrInvalidCommand)
	}

	switch c.Kind {
	case KindPlaceLimit, KindPlaceMarket:
		if c.Size <= 0 || math.IsNaN(c.Size) || math.IsInf(c.Size, 0) {
			return fmt.Errorf("%w: size must be finite and positive", ErrInvalidCommand)
		}
	case KindCancel:
		if c.Size != 0 || c.Price != 0 {
			return fmt.Errorf("%w: cancel command cannot carry size or price", ErrInvalidCommand)
		}
	default:
		return fmt.Errorf("%w: unknown kind %d", ErrInvalidCommand, c.Kind)
	}

	if c.Kind == KindPlaceLimit && (c.Price <= 0 || math.IsNaN(c.Price) || math.IsInf(c.Price, 0)) {
		return fmt.Errorf("%w: limit price must be finite and positive", ErrInvalidCommand)
	}
	return nil
}
