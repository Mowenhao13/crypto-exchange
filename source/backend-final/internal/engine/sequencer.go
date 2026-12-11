package engine

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"
)

const (
	// OrderIDTimestampBits stores milliseconds since OrderIDEpochMillis.
	OrderIDTimestampBits = 41
	OrderIDNodeBits      = 10
	OrderIDSequenceBits  = 12

	MaxOrderIDNodeID     = (1 << OrderIDNodeBits) - 1
	orderIDSequenceMax   = (1 << OrderIDSequenceBits) - 1
	orderIDTimestampMask = (1 << OrderIDTimestampBits) - 1
	orderIDNodeMask      = (1 << OrderIDNodeBits) - 1
	orderIDSequenceMask  = (1 << OrderIDSequenceBits) - 1

	// OrderIDEpochMillis is 2024-01-01T00:00:00Z.
	OrderIDEpochMillis int64 = 1_704_067_200_000

	orderIDTimestampShift = OrderIDNodeBits + OrderIDSequenceBits
	orderIDNodeShift      = OrderIDSequenceBits
)

var (
	ErrOrderIDClockRollback      = errors.New("order id clock moved backwards")
	ErrOrderIDTimestampExhausted = errors.New("order id timestamp range exhausted")
)

// OrderID is a positive 63-bit identifier with this layout:
//
//	bit 63     sign bit, always zero
//	bits 22-62 Unix milliseconds relative to OrderIDEpochMillis
//	bits 12-21 node ID
//	bits 0-11  per-millisecond sequence
type OrderID uint64

type OrderIDParts struct {
	UnixMilli int64
	NodeID    uint16
	Sequence  uint16
}

func ParseOrderID(value string) (OrderID, error) {
	id, err := strconv.ParseUint(value, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse order id: %w", err)
	}
	if id == 0 || id>>63 != 0 {
		return 0, fmt.Errorf("order id must be a positive 63-bit integer")
	}
	return OrderID(id), nil
}

func (id OrderID) String() string {
	return strconv.FormatUint(uint64(id), 10)
}

// ReservationID returns the canonical order reservation identifier without
// allocating an intermediate decimal string.
func (id OrderID) ReservationID() string {
	var buffer [32]byte
	offset := copy(buffer[:], "order:")
	offset += len(strconv.AppendUint(buffer[offset:offset], uint64(id), 10))
	return string(buffer[:offset])
}

func (id OrderID) Uint64() uint64 {
	return uint64(id)
}

func (id OrderID) Parts() OrderIDParts {
	value := uint64(id)
	return OrderIDParts{
		UnixMilli: OrderIDEpochMillis + int64((value>>orderIDTimestampShift)&orderIDTimestampMask),
		NodeID:    uint16((value >> orderIDNodeShift) & orderIDNodeMask),
		Sequence:  uint16(value & orderIDSequenceMask),
	}
}

func (id OrderID) MarshalJSON() ([]byte, error) {
	return []byte(`"` + id.String() + `"`), nil
}

func (id *OrderID) UnmarshalJSON(data []byte) error {
	if id == nil {
		return errors.New("cannot unmarshal order id into nil pointer")
	}
	if string(data) == "null" {
		*id = 0
		return nil
	}

	var value string
	if len(data) > 0 && data[0] == '"' {
		if err := json.Unmarshal(data, &value); err != nil {
			return fmt.Errorf("unmarshal order id: %w", err)
		}
	} else {
		value = string(data)
	}

	parsed, err := ParseOrderID(value)
	if err != nil {
		return err
	}
	*id = parsed
	return nil
}

type OrderIDSequencerConfig struct {
	NodeID uint16
	Now    func() time.Time
	Wait   func(time.Duration)
}

// OrderIDSequencer is the single allocation point for external order IDs.
// Every process must use a unique NodeID.
type OrderIDSequencer struct {
	mu sync.Mutex

	nodeID        uint16
	lastUnixMilli int64
	sequence      uint16
	now           func() time.Time
	wait          func(time.Duration)
}

func NewOrderIDSequencer(nodeID uint16) (*OrderIDSequencer, error) {
	return NewOrderIDSequencerWithConfig(OrderIDSequencerConfig{
		NodeID: nodeID,
		Now:    time.Now,
		Wait:   time.Sleep,
	})
}

func NewOrderIDSequencerWithConfig(config OrderIDSequencerConfig) (*OrderIDSequencer, error) {
	if config.NodeID > MaxOrderIDNodeID {
		return nil, fmt.Errorf("sequencer node id must be between 0 and %d", MaxOrderIDNodeID)
	}
	if config.Now == nil {
		config.Now = time.Now
	}
	if config.Wait == nil {
		config.Wait = time.Sleep
	}

	return &OrderIDSequencer{
		nodeID: config.NodeID,
		now:    config.Now,
		wait:   config.Wait,
	}, nil
}

func (s *OrderIDSequencer) NextOrderID() (OrderID, error) {
	id, err := s.nextID()
	return OrderID(id), err
}

// NextTradeID allocates from the same Snowflake sequence as order IDs. Sharing
// the allocator prevents two independent in-process generators from producing
// the same timestamp/node/sequence tuple.
func (s *OrderIDSequencer) NextTradeID() (uint64, error) {
	return s.nextID()
}

func (s *OrderIDSequencer) nextID() (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for {
		nowMillis := s.now().UnixMilli()
		if nowMillis < s.lastUnixMilli {
			return 0, fmt.Errorf("%w: last=%d now=%d", ErrOrderIDClockRollback, s.lastUnixMilli, nowMillis)
		}

		if nowMillis > s.lastUnixMilli {
			s.lastUnixMilli = nowMillis
			s.sequence = 0
		} else {
			if s.sequence == orderIDSequenceMax {
				s.wait(time.Millisecond)
				continue
			}
			s.sequence++
		}

		relativeMillis := nowMillis - OrderIDEpochMillis
		if relativeMillis < 0 || relativeMillis > orderIDTimestampMask {
			return 0, fmt.Errorf("%w: relative_millis=%d", ErrOrderIDTimestampExhausted, relativeMillis)
		}

		id := uint64(relativeMillis)<<orderIDTimestampShift |
			uint64(s.nodeID)<<orderIDNodeShift |
			uint64(s.sequence)
		return id, nil
	}
}

// Observe advances the sequencer past a previously allocated order ID. WAL
// recovery calls this for IDs allocated by this node before serving traffic.
func (s *OrderIDSequencer) Observe(id OrderID) error {
	if id == 0 || id>>63 != 0 {
		return fmt.Errorf("order id must be a positive 63-bit integer")
	}
	parts := id.Parts()
	relativeMillis := parts.UnixMilli - OrderIDEpochMillis
	if relativeMillis < 0 || relativeMillis > orderIDTimestampMask {
		return fmt.Errorf("%w: relative_millis=%d", ErrOrderIDTimestampExhausted, relativeMillis)
	}
	if parts.NodeID != s.nodeID {
		return nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if parts.UnixMilli > s.lastUnixMilli {
		s.lastUnixMilli = parts.UnixMilli
		s.sequence = parts.Sequence
		return nil
	}
	if parts.UnixMilli == s.lastUnixMilli && parts.Sequence > s.sequence {
		s.sequence = parts.Sequence
	}
	return nil
}

// HighWatermark returns the highest locally allocated/observed ID component at
// the current millisecond and sequence. It is a startup/recovery value, not a
// hot-path allocator.
func (s *OrderIDSequencer) HighWatermark() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lastUnixMilli == 0 {
		return 0
	}
	relativeMillis := s.lastUnixMilli - OrderIDEpochMillis
	if relativeMillis <= 0 || relativeMillis > orderIDTimestampMask {
		return 0
	}
	return uint64(relativeMillis)<<orderIDTimestampShift |
		uint64(s.nodeID)<<orderIDNodeShift |
		uint64(s.sequence)
}
