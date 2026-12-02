package kafka

import (
	"encoding/json"
	"fmt"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/trade"
)

func encodeTradeEvent(event trade.Event) ([]byte, error) {
	if err := event.Validate(); err != nil {
		return nil, err
	}
	payload, err := json.Marshal(event)
	if err != nil {
		return nil, fmt.Errorf("marshal trade event: %w", err)
	}
	return payload, nil
}

func decodeTradeEvent(payload []byte) (trade.Event, error) {
	var event trade.Event
	if err := json.Unmarshal(payload, &event); err != nil {
		return trade.Event{}, fmt.Errorf("unmarshal trade event: %w", err)
	}
	if err := event.Validate(); err != nil {
		return trade.Event{}, err
	}
	return event, nil
}
