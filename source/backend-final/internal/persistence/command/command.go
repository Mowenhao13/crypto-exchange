package command

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/big"
	"slices"
	"sync"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/fixedpoint"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/wal"
)

const (
	commandVersionV1 uint8 = 1
	commandVersionV2 uint8 = 2
	commandVersionV3 uint8 = 3

	commandFixedSizeV1 = 45
	commandFixedSizeV2 = 55
	commandFixedSizeV3 = 63

	minCommandsPerEncodeShard = 1024
	maxPooledEncodeBufferSize = 4 << 20
)

var (
	ErrInvalidCommand  = errors.New("command: invalid command")
	ErrInvalidEncoding = errors.New("command: invalid encoding")
	encodeBufferPool   = sync.Pool{
		New: func() any {
			return new([]byte)
		},
	}
)

type Kind uint8

const (
	KindPlaceLimit Kind = iota + 1
	KindPlaceMarket
	KindCancel
	KindMove
)

func (k Kind) String() string {
	switch k {
	case KindPlaceLimit:
		return "PLACE_LIMIT"
	case KindPlaceMarket:
		return "PLACE_MARKET"
	case KindCancel:
		return "CANCEL"
	case KindMove:
		return "MOVE"
	default:
		return "UNKNOWN"
	}
}

// Command is the durable input to the matching state machine.
type Command struct {
	Kind            Kind
	Market          string
	OrderID         engine.OrderID
	UserID          int64
	Size            engine.QtyLots
	Price           engine.PriceTicks
	ProtectionPrice engine.PriceTicks
	Bid             bool
	Timestamp       int64 // sequencer-assigned accepted time; zero only at ingress
	QuantityUnit    engine.QuantityUnit
	TimeInForce     engine.TimeInForce
	PriceScale      uint8
	QtyScale        uint8
	QuoteScale      uint8
	ScaleVersion    uint32
}

// Journal stores commands before they are applied to the in-memory orderbook.
type Journal struct {
	log *wal.Log
}

// BatchOptions controls command batch encoding.
type BatchOptions struct {
	// EncodeShards divides a batch into contiguous encoding shards. Payloads are
	// still appended to the WAL in their original order.
	EncodeShards int
	// SkipIndexes avoids allocating per-record indexes when the caller only
	// needs durability and does not consume AppendFuture.Wait indexes.
	SkipIndexes bool
}

func Open(dir string, options wal.Options) (*Journal, error) {
	log, err := wal.Open(dir, options)
	if err != nil {
		return nil, err
	}
	return &Journal{log: log}, nil
}

func (j *Journal) Append(ctx context.Context, cmd Command) (*wal.AppendFuture, error) {
	payload, err := Encode(cmd)
	if err != nil {
		return nil, err
	}
	return j.log.Append(ctx, payload)
}

// AppendBatch encodes commands, submits ownership to the asynchronous WAL, and
// returns a future that completes after fdatasync.
func (j *Journal) AppendBatch(
	ctx context.Context,
	commands []Command,
	options BatchOptions,
) (*wal.AppendFuture, error) {
	payloads, buffers, err := encodeCommandBatch(commands, options.EncodeShards)
	if err != nil {
		return nil, err
	}
	future, err := j.log.AppendBatch(ctx, wal.Batch{
		Payloads:    payloads,
		SkipIndexes: options.SkipIndexes,
		Release: func(error) {
			releaseEncodeBuffers(buffers)
		},
	})
	if err != nil {
		releaseEncodeBuffers(buffers)
		return nil, err
	}
	return future, nil
}

// AppendEncodedBatch submits already validated command payloads in order. The
// caller owns the payload buffer until the returned future completes.
func (j *Journal) AppendEncodedBatch(
	ctx context.Context,
	payloads [][]byte,
) (*wal.AppendFuture, error) {
	return j.log.AppendBatch(ctx, wal.Batch{Payloads: payloads})
}

func (j *Journal) Replay(fn func(index uint64, cmd Command) error) error {
	return j.ReplayFrom(0, fn)
}

func (j *Journal) ReplayFrom(start uint64, fn func(index uint64, cmd Command) error) error {
	return j.log.IterateFrom(start, func(record wal.Record) error {
		if IsTransaction(record.Data) {
			tx, err := DecodeTransaction(record.Data)
			if err != nil {
				return fmt.Errorf("command: decode WAL index %d: %w", record.Index, err)
			}
			if IsAccountOnlyTransaction(tx) {
				return nil
			}
			return fn(record.Index, tx.Command)
		}
		cmd, err := Decode(record.Data)
		if err != nil {
			return fmt.Errorf("command: decode WAL index %d: %w", record.Index, err)
		}
		return fn(record.Index, cmd)
	})
}

// ReplayTrustedFrom skips command semantic validation. It is intended for WAL
// records that were validated before durable sequencing.
func (j *Journal) ReplayTrustedFrom(start uint64, fn func(index uint64, cmd Command) error) error {
	return j.log.IterateFrom(start, func(record wal.Record) error {
		if IsTransaction(record.Data) {
			tx, err := DecodeTransactionTrusted(record.Data)
			if err != nil {
				return fmt.Errorf("command: decode WAL index %d: %w", record.Index, err)
			}
			if IsAccountOnlyTransaction(tx) {
				return nil
			}
			return fn(record.Index, tx.Command)
		}
		cmd, err := DecodeTrusted(record.Data)
		if err != nil {
			return fmt.Errorf("command: decode WAL index %d: %w", record.Index, err)
		}
		return fn(record.Index, cmd)
	})
}

func (j *Journal) ReplayTransactionsFrom(
	start uint64,
	fn func(index uint64, tx Transaction) error,
) error {
	return j.log.IterateFrom(start, func(record wal.Record) error {
		var tx Transaction
		var err error
		if IsTransaction(record.Data) {
			tx, err = DecodeTransactionTrusted(record.Data)
		} else {
			var cmd Command
			cmd, err = decode(record.Data, false, false)
			tx = Transaction{Command: cmd}
		}
		if err != nil {
			return fmt.Errorf("command: decode transaction WAL index %d: %w", record.Index, err)
		}
		return fn(record.Index, tx)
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
		if err := cmd.ValidateMarketRules(book.MarketRules()); err != nil {
			return fmt.Errorf("command: replay WAL index %d scale mismatch: %w", index, err)
		}

		var err error
		switch cmd.Kind {
		case KindPlaceLimit:
			_, err = book.PlaceLimitOrderSpec(cmd.Price, cmd.OrderSpec())
		case KindPlaceMarket:
			_, err = book.PlaceMarketOrderSpec(cmd.OrderSpec())
		case KindCancel:
			err = book.CancelOrderByIDAt(cmd.OrderID, cmd.Timestamp)
		case KindMove:
			_, err = book.MoveOrderByIDAt(cmd.OrderID, cmd.Price, cmd.Size, cmd.Timestamp)
		default:
			err = fmt.Errorf("unknown command kind %d", cmd.Kind)
		}
		if err != nil {
			return fmt.Errorf("command: replay WAL index %d (%s): %w", index, cmd.Kind, err)
		}
		return nil
	})
}

// ReplayOrderbooksFastFrom batches already-durable commands per market and
// applies each batch under one orderbook write lock.
func (j *Journal) ReplayOrderbooksFastFrom(
	start uint64,
	books map[string]*engine.Orderbook,
	batchSize int,
) error {
	if batchSize < 1 {
		batchSize = 1_024
	}
	pending := make(map[string][]engine.ReplayOperation, len(books))
	total := 0
	flushMarket := func(market string, operations []engine.ReplayOperation) error {
		book := books[market]
		if book == nil {
			return fmt.Errorf("command: no orderbook for market %q", market)
		}
		if err := book.ReplayBatch(operations); err != nil {
			return fmt.Errorf("command: replay market %q: %w", market, err)
		}
		return nil
	}
	flush := func() error {
		for market, operations := range pending {
			if err := flushMarket(market, operations); err != nil {
				return err
			}
			pending[market] = operations[:0]
		}
		total = 0
		return nil
	}

	err := j.ReplayTrustedFrom(start, func(index uint64, cmd Command) error {
		if books[cmd.Market] == nil {
			return fmt.Errorf("command: no orderbook for market %q at WAL index %d", cmd.Market, index)
		}
		if err := cmd.ValidateMarketRules(books[cmd.Market].MarketRules()); err != nil {
			return fmt.Errorf("command: replay WAL index %d scale mismatch: %w", index, err)
		}
		var kind engine.ReplayOperationKind
		switch cmd.Kind {
		case KindPlaceLimit:
			kind = engine.ReplayPlaceLimit
		case KindPlaceMarket:
			kind = engine.ReplayPlaceMarket
		case KindCancel:
			kind = engine.ReplayCancel
		case KindMove:
			kind = engine.ReplayMove
		default:
			return fmt.Errorf("command: unknown command kind %d", cmd.Kind)
		}
		pending[cmd.Market] = append(pending[cmd.Market], engine.ReplayOperation{
			Kind:      kind,
			Price:     cmd.Price,
			Spec:      cmd.OrderSpec(),
			Timestamp: cmd.Timestamp,
		})
		total++
		if len(pending[cmd.Market]) >= batchSize {
			operations := pending[cmd.Market]
			if err := flushMarket(cmd.Market, operations); err != nil {
				return err
			}
			pending[cmd.Market] = operations[:0]
			total -= len(operations)
		}
		if total >= batchSize*16 {
			return flush()
		}
		return nil
	})
	if err != nil {
		return err
	}
	return flush()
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
		if err := cmd.ValidateMarketRules(book.MarketRules()); err != nil {
			return fmt.Errorf("command: replay WAL index %d scale mismatch: %w", index, err)
		}
		var applyErr error
		switch cmd.Kind {
		case KindPlaceLimit:
			_, applyErr = book.PlaceLimitOrderSpec(cmd.Price, cmd.OrderSpec())
		case KindPlaceMarket:
			_, applyErr = book.PlaceMarketOrderSpec(cmd.OrderSpec())
		case KindCancel:
			applyErr = book.CancelOrderByIDAt(cmd.OrderID, cmd.Timestamp)
		case KindMove:
			_, applyErr = book.MoveOrderByIDAt(cmd.OrderID, cmd.Price, cmd.Size, cmd.Timestamp)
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

func (j *Journal) DurableIndex() uint64 {
	return j.log.DurableIndex()
}

// Stats returns the number of durable writer batches and records.
func (j *Journal) Stats() (batches, records uint64) {
	return j.log.Stats()
}

func (j *Journal) DetailedStats() wal.DetailedStats {
	return j.log.DetailedStats()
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
	return encode(cmd.normalizedScaleMetadata())
}

func IsTransaction(payload []byte) bool {
	return len(payload) > 0 && payload[0] == transactionVersionV1
}

// EncodeIngress encodes a command before the sequencer assigns its authoritative
// timestamp. Stored WAL records must use Encode instead.
func EncodeIngress(cmd Command) ([]byte, error) {
	if err := cmd.ValidateIngress(); err != nil {
		return nil, err
	}
	return encode(cmd.normalizedScaleMetadata())
}

// EncodedSize returns the payload size for a validated command.
func EncodedSize(cmd Command) (int, error) {
	if err := cmd.Validate(); err != nil {
		return 0, err
	}
	return encodedSize(cmd), nil
}

// AppendEncode appends a validated command payload to dst. Reusing dst avoids a
// separate allocation for every command in a WAL batch.
func AppendEncode(dst []byte, cmd Command) ([]byte, error) {
	if err := cmd.Validate(); err != nil {
		return dst, err
	}
	return appendEncode(dst, cmd.normalizedScaleMetadata()), nil
}

func encode(cmd Command) ([]byte, error) {
	return appendEncode(nil, cmd), nil
}

type encodeShardError struct {
	index int
	err   error
}

func encodeCommandBatch(commands []Command, shards int) ([][]byte, []*[]byte, error) {
	if len(commands) == 0 {
		return [][]byte{}, nil, nil
	}
	shards = normalizedEncodeShards(len(commands), shards)
	payloads := make([][]byte, len(commands))
	buffers := make([]*[]byte, shards)
	errs := make([]encodeShardError, shards)

	var wait sync.WaitGroup
	encodeShard := func(shard int) {
		defer wait.Done()
		start, end := encodeShardBounds(len(commands), shards, shard)

		buffer := encodeBufferPool.Get().(*[]byte)
		buf := (*buffer)[:0]
		required := 0
		for i := start; i < end; i++ {
			required += commandFixedSizeV3 + len(commands[i].Market)
		}
		if cap(buf) < required {
			buf = make([]byte, 0, required)
		}

		for i := start; i < end; i++ {
			offset := len(buf)
			var err error
			buf, err = AppendEncode(buf, commands[i])
			if err != nil {
				errs[shard] = encodeShardError{index: i, err: err}
				break
			}
			payloads[i] = buf[offset:len(buf):len(buf)]
		}
		*buffer = buf
		buffers[shard] = buffer
	}

	if shards == 1 {
		wait.Add(1)
		encodeShard(0)
	} else {
		wait.Add(shards)
		for shard := 0; shard < shards; shard++ {
			go encodeShard(shard)
		}
	}
	wait.Wait()

	firstErr := encodeShardError{index: len(commands)}
	for _, shardErr := range errs {
		if shardErr.err != nil && shardErr.index < firstErr.index {
			firstErr = shardErr
		}
	}
	if firstErr.err != nil {
		releaseEncodeBuffers(buffers)
		return nil, nil, firstErr.err
	}
	return payloads, buffers, nil
}

func normalizedEncodeShards(commands, requested int) int {
	if requested <= 1 || commands < 2 {
		return 1
	}
	maxShards := commands / minCommandsPerEncodeShard
	if maxShards < 1 {
		maxShards = 1
	}
	if requested > maxShards {
		requested = maxShards
	}
	if requested > commands {
		requested = commands
	}
	return requested
}

func encodeShardBounds(total, shards, shard int) (int, int) {
	base := total / shards
	remainder := total % shards
	extra := shard
	if extra > remainder {
		extra = remainder
	}
	start := shard*base + extra
	end := start + base
	if shard < remainder {
		end++
	}
	return start, end
}

func releaseEncodeBuffers(buffers []*[]byte) {
	for _, buffer := range buffers {
		if buffer == nil {
			continue
		}
		if cap(*buffer) > maxPooledEncodeBufferSize {
			*buffer = nil
		} else {
			*buffer = (*buffer)[:0]
		}
		encodeBufferPool.Put(buffer)
	}
}

func appendEncode(dst []byte, cmd Command) []byte {
	start := len(dst)
	size := encodedSize(cmd)
	dst = slices.Grow(dst, size)
	dst = dst[:start+size]
	payload := dst[start:]

	marketLen := len(cmd.Market)
	payload[0] = commandVersionV3
	payload[1] = byte(cmd.Kind)
	binary.LittleEndian.PutUint16(payload[2:4], uint16(marketLen))
	binary.LittleEndian.PutUint64(payload[4:12], cmd.OrderID.Uint64())
	binary.LittleEndian.PutUint64(payload[12:20], uint64(cmd.UserID))
	binary.LittleEndian.PutUint64(payload[20:28], uint64(cmd.Size))
	binary.LittleEndian.PutUint64(payload[28:36], uint64(cmd.Price))
	binary.LittleEndian.PutUint64(payload[36:44], uint64(cmd.ProtectionPrice))
	if cmd.Bid {
		payload[44] = 1
	} else {
		payload[44] = 0
	}
	binary.LittleEndian.PutUint64(payload[45:53], uint64(cmd.Timestamp))
	payload[53] = byte(cmd.QuantityUnit)
	payload[54] = byte(cmd.TimeInForce)
	payload[55] = cmd.PriceScale
	payload[56] = cmd.QtyScale
	payload[57] = cmd.QuoteScale
	payload[58] = 0
	binary.LittleEndian.PutUint32(payload[59:63], cmd.ScaleVersion)
	copy(payload[63:], cmd.Market)
	return dst
}

func encodedSize(cmd Command) int {
	return commandFixedSizeV3 + len(cmd.Market)
}

func Decode(payload []byte) (Command, error) {
	if IsTransaction(payload) {
		tx, err := DecodeTransaction(payload)
		if err != nil {
			return Command{}, err
		}
		if IsAccountOnlyTransaction(tx) {
			return Command{}, ErrInvalidCommand
		}
		return tx.Command, nil
	}
	return decode(payload, false, true)
}

// DecodeTrusted skips semantic validation for WAL payloads that were validated
// before durable sequencing.
func DecodeTrusted(payload []byte) (Command, error) {
	if IsTransaction(payload) {
		tx, err := DecodeTransactionTrusted(payload)
		if err != nil {
			return Command{}, err
		}
		if IsAccountOnlyTransaction(tx) {
			return Command{}, ErrInvalidCommand
		}
		return tx.Command, nil
	}
	return decode(payload, false, false)
}

// DecodeIngress accepts commands whose timestamp will be assigned by the
// sequencer. Journal replay must use Decode so stored timestamps are mandatory.
func DecodeIngress(payload []byte) (Command, error) {
	return decode(payload, true, true)
}

func decode(payload []byte, allowUnassignedTimestamp, validate bool) (Command, error) {
	if len(payload) < commandFixedSizeV1 {
		return Command{}, ErrInvalidEncoding
	}
	version := payload[0]
	fixedSize := commandFixedSizeV1
	if version == commandVersionV2 {
		fixedSize = commandFixedSizeV2
	} else if version == commandVersionV3 {
		fixedSize = commandFixedSizeV3
	} else if version != commandVersionV1 {
		return Command{}, ErrInvalidEncoding
	}
	if len(payload) < fixedSize {
		return Command{}, ErrInvalidEncoding
	}
	marketLen := int(binary.LittleEndian.Uint16(payload[2:4]))
	if len(payload) != fixedSize+marketLen {
		return Command{}, ErrInvalidEncoding
	}

	cmd := Command{
		Kind:    Kind(payload[1]),
		Market:  string(payload[fixedSize:]),
		OrderID: engine.OrderID(binary.LittleEndian.Uint64(payload[4:12])),
		UserID:  int64(binary.LittleEndian.Uint64(payload[12:20])),
	}
	if version == commandVersionV1 {
		cmd.Size = legacyFloatQuantity(payload[20:28])
		cmd.Price = legacyFloatPrice(payload[28:36])
		cmd.Bid = payload[36] == 1
		cmd.Timestamp = int64(binary.LittleEndian.Uint64(payload[37:45]))
		cmd.QuantityUnit = engine.QuantityUnitBase
		cmd.TimeInForce = defaultTimeInForce(cmd.Kind)
		cmd.PriceScale = 8
		cmd.QtyScale = 8
		cmd.QuoteScale = 6
		cmd.ScaleVersion = 1
	} else if version == commandVersionV2 {
		cmd.Size = legacyFloatQuantity(payload[20:28])
		cmd.Price = legacyFloatPrice(payload[28:36])
		cmd.Bid = payload[36] == 1
		cmd.Timestamp = int64(binary.LittleEndian.Uint64(payload[37:45]))
		cmd.QuantityUnit = engine.QuantityUnit(payload[45])
		cmd.TimeInForce = engine.TimeInForce(payload[46])
		cmd.ProtectionPrice = legacyFloatPrice(payload[47:55])
		cmd.PriceScale = 8
		cmd.QtyScale = 8
		cmd.QuoteScale = 6
		cmd.ScaleVersion = 1
	} else {
		cmd.Size = engine.QtyLots(int64(binary.LittleEndian.Uint64(payload[20:28])))
		cmd.Price = engine.PriceTicks(int64(binary.LittleEndian.Uint64(payload[28:36])))
		cmd.ProtectionPrice = engine.PriceTicks(int64(binary.LittleEndian.Uint64(payload[36:44])))
		cmd.Bid = payload[44] == 1
		cmd.Timestamp = int64(binary.LittleEndian.Uint64(payload[45:53]))
		cmd.QuantityUnit = engine.QuantityUnit(payload[53])
		cmd.TimeInForce = engine.TimeInForce(payload[54])
		cmd.PriceScale = payload[55]
		cmd.QtyScale = payload[56]
		cmd.QuoteScale = payload[57]
		if payload[58] != 0 {
			return Command{}, ErrInvalidEncoding
		}
		cmd.ScaleVersion = binary.LittleEndian.Uint32(payload[59:63])
	}
	if version != commandVersionV3 && payload[36] > 1 {
		return Command{}, ErrInvalidEncoding
	}
	if version == commandVersionV3 && payload[44] > 1 {
		return Command{}, ErrInvalidEncoding
	}
	if validate {
		var err error
		if allowUnassignedTimestamp {
			err = cmd.ValidateIngress()
		} else {
			err = cmd.Validate()
		}
		if err != nil {
			return Command{}, fmt.Errorf("%w: %v", ErrInvalidEncoding, err)
		}
	}
	return cmd, nil
}

func legacyFloatQuantity(payload []byte) engine.QtyLots {
	return engine.QtyLots(legacyFloatScaled(payload, 8))
}

func legacyFloatPrice(payload []byte) engine.PriceTicks {
	return engine.PriceTicks(legacyFloatScaled(payload, 8))
}

func legacyFloatScaled(payload []byte, scale uint8) int64 {
	value := math.Float64frombits(binary.LittleEndian.Uint64(payload))
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return 0
	}
	rat := new(big.Rat).SetFloat64(value)
	if rat == nil {
		return 0
	}
	rat.Mul(rat, new(big.Rat).SetInt(new(big.Int).Exp(
		big.NewInt(10),
		big.NewInt(int64(scale)),
		nil,
	)))
	quotient := new(big.Int)
	remainder := new(big.Int)
	quotient.QuoRem(rat.Num(), rat.Denom(), remainder)
	if remainder.Sign() != 0 {
		twice := new(big.Int).Lsh(new(big.Int).Abs(remainder), 1)
		if twice.Cmp(rat.Denom()) >= 0 {
			if rat.Sign() < 0 {
				quotient.Sub(quotient, big.NewInt(1))
			} else {
				quotient.Add(quotient, big.NewInt(1))
			}
		}
	}
	if !quotient.IsInt64() {
		return 0
	}
	return quotient.Int64()
}

func (c Command) Validate() error {
	return c.validate(false)
}

// ValidateIngress permits a zero timestamp because the sequencer assigns that
// timestamp before the command becomes durable.
func (c Command) ValidateIngress() error {
	return c.validate(true)
}

func (c Command) validate(allowUnassignedTimestamp bool) error {
	if c.Market == "" {
		return fmt.Errorf("%w: market is empty", ErrInvalidCommand)
	}
	if len(c.Market) > math.MaxUint16 {
		return fmt.Errorf("%w: market is too long", ErrInvalidCommand)
	}
	if c.OrderID == 0 {
		return fmt.Errorf("%w: order ID must be positive", ErrInvalidCommand)
	}
	if c.Timestamp < 0 || (!allowUnassignedTimestamp && c.Timestamp == 0) {
		return fmt.Errorf("%w: timestamp must be positive", ErrInvalidCommand)
	}

	switch c.Kind {
	case KindPlaceLimit, KindPlaceMarket, KindMove:
		if c.Size <= 0 {
			return fmt.Errorf("%w: size must be positive", ErrInvalidCommand)
		}
	case KindCancel:
		if c.Size != 0 || c.Price != 0 {
			return fmt.Errorf("%w: cancel command cannot carry size or price", ErrInvalidCommand)
		}
	default:
		return fmt.Errorf("%w: unknown kind %d", ErrInvalidCommand, c.Kind)
	}

	if (c.Kind == KindPlaceLimit || c.Kind == KindMove) &&
		c.Price <= 0 {
		return fmt.Errorf("%w: limit price must be positive", ErrInvalidCommand)
	}
	if c.QuantityUnit != 0 && c.QuantityUnit != engine.QuantityUnitBase && c.QuantityUnit != engine.QuantityUnitQuote {
		return fmt.Errorf("%w: unknown quantity unit %d", ErrInvalidCommand, c.QuantityUnit)
	}
	if c.QuantityUnit == engine.QuantityUnitQuote && (c.Kind != KindPlaceMarket || !c.Bid) {
		return fmt.Errorf("%w: quote quantity is only supported for market buys", ErrInvalidCommand)
	}
	if c.Kind == KindMove && c.QuantityUnit != 0 && c.QuantityUnit != engine.QuantityUnitBase {
		return fmt.Errorf("%w: move requires base quantity", ErrInvalidCommand)
	}
	if c.TimeInForce != 0 &&
		c.TimeInForce != engine.TimeInForceGTC &&
		c.TimeInForce != engine.TimeInForceIOC &&
		c.TimeInForce != engine.TimeInForceFOK {
		return fmt.Errorf("%w: unknown time in force %d", ErrInvalidCommand, c.TimeInForce)
	}
	if c.TimeInForce == engine.TimeInForceFOK && c.Kind != KindPlaceLimit {
		return fmt.Errorf("%w: FOK is only supported for limit orders", ErrInvalidCommand)
	}
	if c.Kind == KindPlaceMarket && c.TimeInForce != 0 && c.TimeInForce != engine.TimeInForceIOC {
		return fmt.Errorf("%w: market orders require IOC", ErrInvalidCommand)
	}
	if c.Kind == KindMove && c.TimeInForce != 0 && c.TimeInForce != engine.TimeInForceGTC {
		return fmt.Errorf("%w: move orders require GTC", ErrInvalidCommand)
	}
	if c.Kind == KindMove && c.ProtectionPrice != 0 {
		return fmt.Errorf("%w: move cannot carry a protection price", ErrInvalidCommand)
	}
	if c.ProtectionPrice < 0 {
		return fmt.Errorf("%w: protection price must be non-negative", ErrInvalidCommand)
	}
	if err := c.validateScaleMetadata(); err != nil {
		return err
	}
	return nil
}

func (c Command) validateScaleMetadata() error {
	if c.PriceScale == 0 && c.QtyScale == 0 && c.QuoteScale == 0 && c.ScaleVersion == 0 {
		return nil
	}
	if c.PriceScale > fixedpoint.MaxScale ||
		c.QtyScale > fixedpoint.MaxScale ||
		c.QuoteScale > fixedpoint.MaxScale {
		return fmt.Errorf("%w: scale exceeds %d", ErrInvalidCommand, fixedpoint.MaxScale)
	}
	if c.ScaleVersion == 0 {
		return fmt.Errorf("%w: scale version must be positive", ErrInvalidCommand)
	}
	return nil
}

// ValidateMarketRules rejects commands produced under a different scale
// version before they can mutate a recovered orderbook.
func (c Command) ValidateMarketRules(rules engine.MarketRules) error {
	if c.ScaleVersion == 0 {
		return nil
	}
	return rules.ValidateScaleMetadata(c.PriceScale, c.QtyScale, c.QuoteScale, c.ScaleVersion)
}

func (c Command) normalizedScaleMetadata() Command {
	if c.PriceScale == 0 && c.QtyScale == 0 && c.QuoteScale == 0 && c.ScaleVersion == 0 {
		rules := engine.DefaultMarketRules()
		c.PriceScale = rules.PriceScale
		c.QtyScale = rules.QtyScale
		c.QuoteScale = rules.QuoteScale
		c.ScaleVersion = rules.ScaleVersion
	}
	return c
}

func (c Command) Order() *engine.Order {
	return engine.NewOrderWithSpec(c.OrderSpec())
}

func (c Command) OrderSpec() engine.OrderSpec {
	return engine.OrderSpec{
		ID:              c.OrderID,
		UserID:          c.UserID,
		Size:            c.Size,
		Bid:             c.Bid,
		Timestamp:       c.Timestamp,
		Type:            orderType(c.Kind),
		QuantityUnit:    c.QuantityUnit,
		TimeInForce:     c.TimeInForce,
		ProtectionPrice: c.ProtectionPrice,
		PriceScale:      c.PriceScale,
		QtyScale:        c.QtyScale,
		QuoteScale:      c.QuoteScale,
		ScaleVersion:    c.ScaleVersion,
	}
}

func orderType(kind Kind) engine.OrderType {
	if kind == KindPlaceMarket {
		return engine.OrderTypeMarket
	}
	return engine.OrderTypeLimit
}

func defaultTimeInForce(kind Kind) engine.TimeInForce {
	if kind == KindPlaceMarket {
		return engine.TimeInForceIOC
	}
	return engine.TimeInForceGTC
}
