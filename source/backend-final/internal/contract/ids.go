// Package contract defines the controlled performance contracts shared between
// the architecture runtime shell and the pure deterministic hot-path cores.
//
// All hot-path value types in this package are recursively pointer-free
// (GC noscan), use fixed-point integers and interned numeric IDs instead of
// strings, and carry value-typed RejectCode instead of error interfaces.
package contract

import "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/fixedpoint"

type (
	PriceTicks = fixedpoint.PriceTicks
	QtyLots    = fixedpoint.QtyLots
	QuoteUnits = fixedpoint.QuoteUnits
)

// MarketID is a globally unique, interned identifier for a trading pair.
// Zero is reserved as the invalid/unset sentinel.
type MarketID uint16

// MarketSlot is a dense 0-based index into a shard's local orderbook slice.
type MarketSlot uint16

// AssetID is a globally unique, interned identifier for a currency/asset.
// Zero is reserved as the invalid/unset sentinel.
type AssetID uint16

// OrderID is a monotonically unique identifier assigned by the architecture
// layer before a command enters the deterministic state machine.
type OrderID uint64

// UserID identifies an account owner inside the hot path.
type UserID int64

// InvalidMarketSlot marks an unassigned local shard slot.
const InvalidMarketSlot MarketSlot = ^MarketSlot(0)

// MarketRules defines the fixed-point precision and alignment constraints for
// one market. It contains only scalar fields so it is GC noscan.
type MarketRules struct {
	PriceTick    PriceTicks
	BaseLotSize  QtyLots
	QuoteStep    QuoteUnits
	ScaleVersion uint32
	PriceScale   uint8
	QtyScale     uint8
	QuoteScale   uint8
	_            uint8
}

// DefaultMarketRules returns the repository's default fixed-point rules.
func DefaultMarketRules() MarketRules {
	return MarketRules{
		PriceTick:    1,
		BaseLotSize:  1,
		QuoteStep:    1,
		ScaleVersion: 1,
		PriceScale:   8,
		QtyScale:     8,
		QuoteScale:   6,
	}
}

// Validate checks rule consistency without allocating errors.
func (r MarketRules) Validate() RejectCode {
	if r.PriceScale > fixedpoint.MaxScale ||
		r.QtyScale > fixedpoint.MaxScale ||
		r.QuoteScale > fixedpoint.MaxScale {
		return RejectInvalidMarketRules
	}
	if r.PriceTick <= 0 || r.BaseLotSize <= 0 || r.QuoteStep <= 0 || r.ScaleVersion == 0 {
		return RejectInvalidMarketRules
	}
	return RejectNone
}

// ValidateScaleMetadata verifies command scale metadata matches book rules.
// A zero scaleVersion is treated as unspecified for backward compatibility.
func (r MarketRules) ValidateScaleMetadata(
	priceScale uint8,
	qtyScale uint8,
	quoteScale uint8,
	scaleVersion uint32,
) RejectCode {
	if scaleVersion == 0 {
		return RejectNone
	}
	if priceScale != r.PriceScale ||
		qtyScale != r.QtyScale ||
		quoteScale != r.QuoteScale ||
		scaleVersion != r.ScaleVersion {
		return RejectScaleMismatch
	}
	return RejectNone
}

// ValidatePrice checks positivity and tick alignment.
func (r MarketRules) ValidatePrice(price PriceTicks) RejectCode {
	if price <= 0 {
		return RejectPriceNotPositive
	}
	if price%r.PriceTick != 0 {
		return RejectPriceTickMisaligned
	}
	return RejectNone
}

// ValidateBaseQuantity checks positivity and lot alignment.
func (r MarketRules) ValidateBaseQuantity(quantity QtyLots) RejectCode {
	if quantity <= 0 {
		return RejectQtyNotPositive
	}
	if quantity%r.BaseLotSize != 0 {
		return RejectQtyLotMisaligned
	}
	return RejectNone
}

// ValidateQuoteQuantity checks positivity and quote-step alignment.
func (r MarketRules) ValidateQuoteQuantity(quantity QuoteUnits) RejectCode {
	if quantity <= 0 {
		return RejectQtyNotPositive
	}
	if quantity%r.QuoteStep != 0 {
		return RejectQuoteStepMisaligned
	}
	return RejectNone
}
