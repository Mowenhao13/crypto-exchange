package matchingrpc

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"
)

const (
	maxFrameBytes = 4 << 20 // 4 MiB hard bound against unbounded frame allocation
)

type CommandType string

const (
	CmdPlaceLimit  CommandType = "PLACE_LIMIT"
	CmdPlaceMarket CommandType = "PLACE_MARKET"
	CmdCancelOrder CommandType = "CANCEL_ORDER"
	CmdGetSnapshot CommandType = "GET_SNAPSHOT"
)

type StatusCode string

const (
	StatusOK            StatusCode = "OK"
	StatusRejected      StatusCode = "REJECTED"
	StatusOverloaded    StatusCode = "OVERLOADED"
	StatusNotLeader     StatusCode = "NOT_LEADER"
	StatusEpochMismatch StatusCode = "EPOCH_MISMATCH"
	StatusInternalError StatusCode = "INTERNAL_ERROR"
)

var (
	ErrOverloaded    = errors.New("matchingrpc: admission overloaded")
	ErrNotLeader     = errors.New("matchingrpc: node is not shard leader")
	ErrEpochMismatch = errors.New("matchingrpc: stale fencing epoch")
)

// Request is the cross-process wire message from gateway to matching-core.
type Request struct {
	RequestID     uint64      `json:"request_id"`
	ShardID       string      `json:"shard_id"`
	ExpectedEpoch uint64      `json:"expected_epoch"`
	Symbol        string      `json:"symbol"`
	Type          CommandType `json:"type"`
	UserID        int64       `json:"user_id"`
	ClientOrderID string      `json:"client_order_id,omitempty"`
	OrderID       uint64      `json:"order_id,omitempty"`
	Bid           bool        `json:"bid,omitempty"`
	PriceTicks    int64       `json:"price_ticks,omitempty"`
	QtyLots       int64       `json:"qty_lots,omitempty"`
	SubmittedAt   time.Time   `json:"submitted_at"`
	TraceParent   string      `json:"traceparent,omitempty"`
}

// FillEvent represents a matched execution returned from matching-core.
type FillEvent struct {
	TradeID    uint64 `json:"trade_id"`
	MakerID    uint64 `json:"maker_id"`
	TakerID    uint64 `json:"taker_id"`
	PriceTicks int64  `json:"price_ticks"`
	QtyLots    int64  `json:"qty_lots"`
}

// Response is the cross-process reply after Submission Completion (durable + applied).
type Response struct {
	RequestID     uint64      `json:"request_id"`
	Status        StatusCode  `json:"status"`
	CurrentEpoch  uint64      `json:"current_epoch"`
	SequenceIndex uint64      `json:"sequence_index,omitempty"`
	AcceptedUnix  int64       `json:"accepted_unix_ns,omitempty"`
	OrderID       uint64      `json:"order_id,omitempty"`
	Fills         []FillEvent `json:"fills,omitempty"`
	Error         string      `json:"error,omitempty"`
	LeaderHint    string      `json:"leader_hint,omitempty"`
}

func writeFrame(w io.Writer, v any) error {
	payload, err := json.Marshal(v)
	if err != nil {
		return err
	}
	if len(payload) > maxFrameBytes {
		return fmt.Errorf("matchingrpc: frame exceeds %d bytes", maxFrameBytes)
	}
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(payload)))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	_, err = w.Write(payload)
	return err
}

func readFrame(r *bufio.Reader, dst any) error {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if n == 0 || n > maxFrameBytes {
		return fmt.Errorf("matchingrpc: invalid frame size %d", n)
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		return err
	}
	return json.Unmarshal(buf, dst)
}
