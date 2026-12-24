package privatedata

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/marketdata"
)

// FeedMarketStream projects matching-core public events into the private hub.
// In the initial Phase 3 topology, every replica consumes the same event stream
// and filters locally by online user; this preserves correctness while keeping
// the service stateless and horizontally scalable.
func FeedMarketStream(ctx context.Context, stream *marketdata.Stream, hub *Hub) error {
	if stream == nil || hub == nil {
		return errors.New("privatedata: stream and hub are required")
	}
	projector := NewProjector(hub)
	ch, history, closeFn, err := stream.Subscribe(4096)
	if err != nil {
		return err
	}
	defer closeFn()
	apply := func(event marketdata.StreamEvent) error {
		var payload marketdata.EngineEvent
		if err := json.Unmarshal(event.Payload, &payload); err != nil {
			return err
		}
		engineEvent, err := payload.Engine()
		if err != nil {
			return err
		}
		if engineEvent.Kind == engine.EventKindTrade && engineEvent.Trade.TradeID == 0 {
			// The matching-core public stream is denormalized but may omit the
			// trade ID in legacy fixtures. Production events always carry it.
			return nil
		}
		projector.Apply(engineEvent)
		return nil
	}
	for _, event := range history {
		if err := apply(event); err != nil {
			return err
		}
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case event, ok := <-ch:
			if !ok {
				return nil
			}
			if err := apply(event); err != nil {
				return err
			}
		}
	}
}
