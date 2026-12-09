package partition

import (
	"errors"
	"fmt"
	"io"
	"sort"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/marketmodel"
	itchreplay "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/replay/itch"
)

type StockWeight struct {
	StockLocate    uint16
	Stock          string
	Market         string
	TotalMessages  int64
	PeakMessages1s int64
}

type scanState struct {
	total  int64
	peak   int64
	second uint64
	count  int64
}

func Scan(source, quote string) ([]StockWeight, error) {
	reader, err := itchreplay.Open(source)
	if err != nil {
		return nil, err
	}
	defer reader.Close()

	stats := make(map[uint16]*scanState)
	for {
		message, err := reader.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		if message.Stock == "" || message.TimestampNanos == 0 {
			continue
		}
		state := stats[message.StockLocate]
		if state == nil {
			state = &scanState{}
			stats[message.StockLocate] = state
		}
		second := message.TimestampNanos / uint64(1_000_000_000)
		if state.count == 0 || second != state.second {
			state.second = second
			state.count = 0
		}
		state.count++
		state.total++
		if state.count > state.peak {
			state.peak = state.count
		}
	}

	stocks := reader.Stocks()
	weights := make([]StockWeight, 0, len(stats))
	for locate, state := range stats {
		stock := stocks[locate]
		if stock == "" {
			continue
		}
		market, err := marketmodel.MarketNameForStock(stock, locate, quote)
		if err != nil {
			return nil, fmt.Errorf(
				"partition: market for %q locate=%d: %w",
				stock,
				locate,
				err,
			)
		}
		weights = append(weights, StockWeight{
			StockLocate:    locate,
			Stock:          stock,
			Market:         market,
			TotalMessages:  state.total,
			PeakMessages1s: state.peak,
		})
	}
	sort.Slice(weights, func(i, j int) bool {
		if weights[i].PeakMessages1s != weights[j].PeakMessages1s {
			return weights[i].PeakMessages1s > weights[j].PeakMessages1s
		}
		if weights[i].TotalMessages != weights[j].TotalMessages {
			return weights[i].TotalMessages > weights[j].TotalMessages
		}
		return weights[i].StockLocate < weights[j].StockLocate
	})
	return weights, nil
}
