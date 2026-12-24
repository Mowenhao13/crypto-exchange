package marketdata

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"time"
)

const maxStreamFrameBytes = 4 << 20

// FollowMarketStream connects to a matching-core public event stream and
// forwards CanonicalMarketEvent frames into stream until ctx is cancelled.
// The published stream envelope is byte-identical to the canonical event.
func FollowMarketStream(ctx context.Context, addr string, stream *Stream) error {
	dialer := net.Dialer{Timeout: 2 * time.Second}
	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return err
	}
	defer conn.Close()
	go func() {
		<-ctx.Done()
		_ = conn.Close()
	}()

	reader := bufio.NewReaderSize(conn, 64<<10)
	for {
		event, err := readStreamEvent(reader)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
		stream.Publish(event)
	}
}

// CanonicalMarketEvent is the wire shape emitted by matching-core's public
// market-event listener.
type CanonicalMarketEvent struct {
	Epoch        uint64          `json:"epoch"`
	Sequence     uint64          `json:"sequence"`
	Market       string          `json:"market"`
	PriceScale   uint8           `json:"price_scale"`
	QtyScale     uint8           `json:"qty_scale"`
	QuoteScale   uint8           `json:"quote_scale"`
	ScaleVersion uint32          `json:"scale_version"`
	Kind         string          `json:"kind"`
	Payload      json.RawMessage `json:"payload"`
}

func readStreamEvent(r *bufio.Reader) (StreamEvent, error) {
	var header [4]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return StreamEvent{}, err
	}
	size := binary.BigEndian.Uint32(header[:])
	if size == 0 || size > maxStreamFrameBytes {
		return StreamEvent{}, fmt.Errorf("marketdata: invalid stream frame size %d", size)
	}
	payload := make([]byte, size)
	if _, err := io.ReadFull(r, payload); err != nil {
		return StreamEvent{}, err
	}
	var event CanonicalMarketEvent
	if err := json.Unmarshal(payload, &event); err != nil {
		return StreamEvent{}, err
	}
	if event.Market == "" || event.Sequence == 0 || len(event.Payload) == 0 {
		return StreamEvent{}, fmt.Errorf("marketdata: invalid stream envelope")
	}
	return StreamEvent{
		Epoch:        event.Epoch,
		Sequence:     event.Sequence,
		Market:       event.Market,
		PriceScale:   event.PriceScale,
		QtyScale:     event.QtyScale,
		QuoteScale:   event.QuoteScale,
		ScaleVersion: event.ScaleVersion,
		Kind:         event.Kind,
		Payload:      event.Payload,
	}, nil
}
