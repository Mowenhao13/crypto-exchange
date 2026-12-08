package snapshot

import (
	"context"
	"fmt"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
)

// WriteBundle is the materialized Snapshot API for callers that already own a
// detached BookSnapshot. The persisted representation is always Bundle V2
// containing V4 entries.
func WriteBundle(path string, snapshots []Snapshot) (int64, error) {
	sources, err := snapshotSources(snapshots)
	if err != nil {
		return 0, err
	}
	return WriteBundleStream(
		context.Background(),
		path,
		sources,
		StreamOptions{Validated: true},
	)
}

// WriteBundleValidated is retained as an explicit intent alias.
func WriteBundleValidated(path string, snapshots []Snapshot) (int64, error) {
	return WriteBundle(path, snapshots)
}

func snapshotSources(snapshots []Snapshot) ([]BookSource, error) {
	if len(snapshots) > maxBundleEntries {
		return nil, fmt.Errorf("snapshot: too many bundle entries: %d", len(snapshots))
	}
	sources := make([]BookSource, 0, len(snapshots))
	for _, snapshot := range snapshots {
		if err := validateSnapshot(snapshot); err != nil {
			return nil, err
		}
		book := engine.NewOrderbookWithTradeHistory(false)
		if err := book.SetMarketRules(engine.MarketRules{
			PriceScale:   snapshot.PriceScale,
			QtyScale:     snapshot.QtyScale,
			QuoteScale:   snapshot.QuoteScale,
			PriceTick:    1,
			BaseLotSize:  1,
			QuoteStep:    1,
			ScaleVersion: snapshot.ScaleVersion,
		}); err != nil {
			return nil, err
		}
		if err := book.RestoreValidated(snapshot.Book); err != nil {
			return nil, err
		}
		sources = append(sources, BookSource{
			Market:    snapshot.Market,
			WALIndex:  snapshot.WALIndex,
			Timestamp: snapshot.Timestamp,
			Book:      book,
		})
	}
	return sources, nil
}

// ReadBundle restores Bundle V2/V4 into detached Snapshot values.
func ReadBundle(path string, expectedEntries int) ([]Snapshot, int64, error) {
	books := make(map[string]*engine.Orderbook)
	headers, read, err := ReadBundleStream(
		context.Background(),
		path,
		expectedEntries,
		func(header Header) (*engine.Orderbook, error) {
			if _, exists := books[header.Market]; exists {
				return nil, fmt.Errorf("snapshot: duplicate market %q", header.Market)
			}
			book := engine.NewOrderbookWithTradeHistory(false)
			books[header.Market] = book
			return book, nil
		},
		StreamOptions{Validated: true},
	)
	if err != nil {
		return nil, read, err
	}
	result := make([]Snapshot, 0, len(headers))
	for _, header := range headers {
		book := books[header.Market]
		if book == nil {
			return nil, read, fmt.Errorf("snapshot: missing restored market %q", header.Market)
		}
		result = append(result, Snapshot{
			Market:       header.Market,
			PriceScale:   header.PriceScale,
			QtyScale:     header.QtyScale,
			QuoteScale:   header.QuoteScale,
			ScaleVersion: header.ScaleVersion,
			WALIndex:     header.WALIndex,
			Timestamp:    header.Timestamp,
			Book:         book.Snapshot(),
		})
	}
	return result, read, nil
}
