package contract

// RejectCode is the zero-allocation deterministic rejection code returned by
// hot-path cores. Infrastructure errors are never encoded here.
type RejectCode uint16

const (
	RejectNone RejectCode = iota

	// Market and order validation rejections (1..99).
	RejectUnknownMarket
	RejectInvalidMarketRules
	RejectScaleMismatch
	RejectInvalidCommandKind
	RejectInvalidOrderID
	RejectDuplicateOrderID
	RejectInvalidTimestamp
	RejectPriceNotPositive
	RejectPriceTickMisaligned
	RejectQtyNotPositive
	RejectQtyLotMisaligned
	RejectQuoteStepMisaligned
	RejectUnsupportedTimeInForce
	RejectUnsupportedQuantityUnit
	RejectQuoteLimitNotSupported
	RejectQuoteSellNotSupported
	RejectNegativeProtectionPrice
	RejectOrderNotFound
	RejectInvalidUserID

	// Risk and hot-ledger deterministic rejections (100..199).
	RejectInsufficientBalance RejectCode = 100 + iota
	RejectReservationConflict
	RejectUnknownReservation
	RejectInvalidAmount
	RejectInvalidAsset

	// Deterministic arena capacity protection (200..299).
	RejectOrderArenaExhausted RejectCode = 200 + iota
	RejectLimitArenaExhausted
	RejectAccountArenaExhausted
	RejectReservationArenaExhausted
)

// IsRejected reports whether the code represents a rejection.
func (c RejectCode) IsRejected() bool {
	return c != RejectNone
}

// String returns a static human-readable name for the rejection code.
func (c RejectCode) String() string {
	switch c {
	case RejectNone:
		return "NONE"
	case RejectUnknownMarket:
		return "UNKNOWN_MARKET"
	case RejectInvalidMarketRules:
		return "INVALID_MARKET_RULES"
	case RejectScaleMismatch:
		return "SCALE_MISMATCH"
	case RejectInvalidCommandKind:
		return "INVALID_COMMAND_KIND"
	case RejectInvalidOrderID:
		return "INVALID_ORDER_ID"
	case RejectDuplicateOrderID:
		return "DUPLICATE_ORDER_ID"
	case RejectInvalidTimestamp:
		return "INVALID_TIMESTAMP"
	case RejectPriceNotPositive:
		return "PRICE_NOT_POSITIVE"
	case RejectPriceTickMisaligned:
		return "PRICE_TICK_MISALIGNED"
	case RejectQtyNotPositive:
		return "QTY_NOT_POSITIVE"
	case RejectQtyLotMisaligned:
		return "QTY_LOT_MISALIGNED"
	case RejectQuoteStepMisaligned:
		return "QUOTE_STEP_MISALIGNED"
	case RejectUnsupportedTimeInForce:
		return "UNSUPPORTED_TIME_IN_FORCE"
	case RejectUnsupportedQuantityUnit:
		return "UNSUPPORTED_QUANTITY_UNIT"
	case RejectQuoteLimitNotSupported:
		return "QUOTE_LIMIT_NOT_SUPPORTED"
	case RejectQuoteSellNotSupported:
		return "QUOTE_SELL_NOT_SUPPORTED"
	case RejectNegativeProtectionPrice:
		return "NEGATIVE_PROTECTION_PRICE"
	case RejectOrderNotFound:
		return "ORDER_NOT_FOUND"
	case RejectInvalidUserID:
		return "INVALID_USER_ID"
	case RejectInsufficientBalance:
		return "INSUFFICIENT_BALANCE"
	case RejectReservationConflict:
		return "RESERVATION_CONFLICT"
	case RejectUnknownReservation:
		return "UNKNOWN_RESERVATION"
	case RejectInvalidAmount:
		return "INVALID_AMOUNT"
	case RejectInvalidAsset:
		return "INVALID_ASSET"
	case RejectOrderArenaExhausted:
		return "ORDER_ARENA_EXHAUSTED"
	case RejectLimitArenaExhausted:
		return "LIMIT_ARENA_EXHAUSTED"
	case RejectAccountArenaExhausted:
		return "ACCOUNT_ARENA_EXHAUSTED"
	case RejectReservationArenaExhausted:
		return "RESERVATION_ARENA_EXHAUSTED"
	default:
		return "UNKNOWN_REJECT"
	}
}

// Message returns a static message suitable for cold-path client responses.
func (c RejectCode) Message() string {
	switch c {
	case RejectNone:
		return ""
	case RejectUnknownMarket:
		return "unknown market"
	case RejectInvalidMarketRules:
		return "invalid market rules"
	case RejectScaleMismatch:
		return "market scale mismatch"
	case RejectInvalidCommandKind:
		return "invalid command kind"
	case RejectInvalidOrderID:
		return "order id must be positive"
	case RejectDuplicateOrderID:
		return "order already exists"
	case RejectInvalidTimestamp:
		return "order timestamp must be positive"
	case RejectPriceNotPositive:
		return "price must be positive"
	case RejectPriceTickMisaligned:
		return "price is not aligned to tick size"
	case RejectQtyNotPositive:
		return "quantity must be positive"
	case RejectQtyLotMisaligned:
		return "quantity is not aligned to lot size"
	case RejectQuoteStepMisaligned:
		return "quote quantity is not aligned to step size"
	case RejectUnsupportedTimeInForce:
		return "unsupported time in force"
	case RejectUnsupportedQuantityUnit:
		return "unsupported quantity unit"
	case RejectQuoteLimitNotSupported:
		return "quote quantity limit orders are not supported"
	case RejectQuoteSellNotSupported:
		return "quote quantity is only supported for market buys"
	case RejectNegativeProtectionPrice:
		return "market protection price must be non-negative"
	case RejectOrderNotFound:
		return "order not found"
	case RejectInvalidUserID:
		return "user id must be positive"
	case RejectInsufficientBalance:
		return "insufficient available balance"
	case RejectReservationConflict:
		return "reservation conflict"
	case RejectUnknownReservation:
		return "unknown reservation"
	case RejectInvalidAmount:
		return "amount must be positive"
	case RejectInvalidAsset:
		return "invalid asset"
	case RejectOrderArenaExhausted:
		return "order arena exhausted"
	case RejectLimitArenaExhausted:
		return "limit arena exhausted"
	case RejectAccountArenaExhausted:
		return "account arena exhausted"
	case RejectReservationArenaExhausted:
		return "reservation arena exhausted"
	default:
		return "request rejected"
	}
}

// HTTPStatus maps a deterministic rejection code to an HTTP status at the
// cold-path gateway boundary.
func (c RejectCode) HTTPStatus() int {
	switch c {
	case RejectNone:
		return 200
	case RejectOrderNotFound, RejectUnknownReservation, RejectUnknownMarket:
		return 404
	case RejectDuplicateOrderID, RejectReservationConflict:
		return 409
	case RejectInsufficientBalance:
		return 422
	case RejectOrderArenaExhausted,
		RejectLimitArenaExhausted,
		RejectAccountArenaExhausted,
		RejectReservationArenaExhausted:
		return 503
	default:
		return 400
	}
}
