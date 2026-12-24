package fixedpoint

import (
	"fmt"
	"math"
	"math/big"
	"math/bits"
	"strconv"
	"strings"
)

// PriceTicks is a price expressed in the market's configured price scale.
type PriceTicks int64

// QtyLots is a quantity expressed in the market's configured quantity scale.
type QtyLots int64

// QuoteUnits is a quote-asset amount in that asset's smallest unit.
type QuoteUnits int64

// MaxScale is the largest decimal scale accepted by the fixed-point helpers.
const MaxScale uint8 = 18

// ParseInt64 parses a base-10 decimal string into an integer at the given
// scale without passing through float64.
func ParseInt64(value string, scale uint8) (int64, error) {
	if scale > MaxScale {
		return 0, fmt.Errorf("fixedpoint: scale %d exceeds %d", scale, MaxScale)
	}
	raw := strings.TrimSpace(value)
	if raw == "" {
		return 0, fmt.Errorf("fixedpoint: empty decimal")
	}

	negative := false
	switch raw[0] {
	case '-':
		negative = true
		raw = raw[1:]
	case '+':
		raw = raw[1:]
	}
	if raw == "" {
		return 0, fmt.Errorf("fixedpoint: invalid decimal")
	}

	whole, fraction, hasFraction := strings.Cut(raw, ".")
	if whole == "" {
		whole = "0"
	}
	if !decimalDigits(whole) || (hasFraction && !decimalDigitsAllowEmpty(fraction)) {
		return 0, fmt.Errorf("fixedpoint: invalid decimal %q", value)
	}
	if len(fraction) > int(scale) {
		for _, digit := range fraction[scale:] {
			if digit != '0' {
				return 0, fmt.Errorf(
					"fixedpoint: decimal %q has more than %d fractional digits",
					value,
					scale,
				)
			}
		}
		fraction = fraction[:scale]
	}
	if len(fraction) < int(scale) {
		fraction += strings.Repeat("0", int(scale)-len(fraction))
	}

	digits := strings.TrimLeft(whole+fraction, "0")
	if digits == "" {
		return 0, nil
	}
	integer := new(big.Int)
	if _, ok := integer.SetString(digits, 10); !ok {
		return 0, fmt.Errorf("fixedpoint: invalid decimal %q", value)
	}
	if negative {
		integer.Neg(integer)
	}
	if !integer.IsInt64() {
		return 0, fmt.Errorf("fixedpoint: decimal %q overflows int64", value)
	}
	return integer.Int64(), nil
}

// FormatInt64 renders an integer at the given decimal scale with exactly
// scale fractional digits.
func FormatInt64(value int64, scale uint8) string {
	if scale == 0 {
		return strconv.FormatInt(value, 10)
	}
	if scale > MaxScale {
		scale = MaxScale
	}
	negative := value < 0
	var mag uint64
	if negative {
		mag = uint64(-(value + 1)) + 1
	} else {
		mag = uint64(value)
	}
	var numBuf [20]byte
	digits := strconv.AppendUint(numBuf[:0], mag, 10)

	s := int(scale)
	var outBuf [48]byte
	out := outBuf[:0]
	if negative {
		out = append(out, '-')
	}
	if len(digits) <= s {
		out = append(out, '0', '.')
		for i := 0; i < s-len(digits); i++ {
			out = append(out, '0')
		}
		out = append(out, digits...)
		return string(out)
	}
	split := len(digits) - s
	out = append(out, digits[:split]...)
	out = append(out, '.')
	out = append(out, digits[split:]...)
	return string(out)
}

// MulDivRound computes round(priceTicks*qtyLots*10^quoteScale /
// (10^priceScale*10^qtyScale)) using integer arithmetic.
func MulDivRound(
	priceTicks int64,
	qtyLots int64,
	priceScale uint8,
	qtyScale uint8,
	quoteScale uint8,
) (int64, error) {
	if priceTicks <= 0 || qtyLots <= 0 {
		return 0, fmt.Errorf("fixedpoint: price and quantity must be positive")
	}
	if priceScale > MaxScale || qtyScale > MaxScale || quoteScale > MaxScale {
		return 0, fmt.Errorf("fixedpoint: scale exceeds %d", MaxScale)
	}
	if quoteScale <= priceScale+qtyScale {
		exponent := priceScale + qtyScale - quoteScale
		if exponent <= 19 {
			denominator := pow10Uint64(exponent)
			if uint64(priceTicks) <= math.MaxUint64/uint64(qtyLots) {
				product := uint64(priceTicks) * uint64(qtyLots)
				quotient := product / denominator
				remainder := product % denominator
				if remainder >= (denominator+1)/2 {
					quotient++
				}
				if quotient > math.MaxInt64 {
					return 0, fmt.Errorf("fixedpoint: quote amount overflows int64")
				}
				return int64(quotient), nil
			}
			high, low := bits.Mul64(uint64(priceTicks), uint64(qtyLots))
			if high < denominator {
				quotient, remainder := bits.Div64(high, low, denominator)
				if remainder >= (denominator+1)/2 {
					if quotient == math.MaxUint64 {
						return 0, fmt.Errorf("fixedpoint: quote amount overflows uint64")
					}
					quotient++
				}
				if quotient > math.MaxInt64 {
					return 0, fmt.Errorf("fixedpoint: quote amount overflows int64")
				}
				return int64(quotient), nil
			}
		}
	}

	numerator := new(big.Int).Mul(big.NewInt(priceTicks), big.NewInt(qtyLots))
	numerator.Mul(numerator, pow10(quoteScale))
	denominator := new(big.Int).Mul(pow10(priceScale), pow10(qtyScale))

	quotient := new(big.Int)
	remainder := new(big.Int)
	quotient.QuoRem(numerator, denominator, remainder)
	if remainder.Sign() > 0 {
		twiceRemainder := new(big.Int).Lsh(remainder, 1)
		if twiceRemainder.Cmp(denominator) >= 0 {
			quotient.Add(quotient, big.NewInt(1))
		}
	}
	if !quotient.IsInt64() {
		return 0, fmt.Errorf("fixedpoint: quote amount overflows int64")
	}
	return quotient.Int64(), nil
}

// BaseLotsForQuote returns the largest quantity whose exact quote value does
// not exceed quoteUnits.
func BaseLotsForQuote(
	quoteUnits int64,
	priceTicks int64,
	priceScale uint8,
	qtyScale uint8,
	quoteScale uint8,
) (int64, error) {
	if quoteUnits <= 0 || priceTicks <= 0 {
		return 0, fmt.Errorf("fixedpoint: quote amount and price must be positive")
	}
	if priceScale > MaxScale || qtyScale > MaxScale || quoteScale > MaxScale {
		return 0, fmt.Errorf("fixedpoint: scale exceeds %d", MaxScale)
	}

	numerator := new(big.Int).Mul(big.NewInt(quoteUnits), pow10(priceScale))
	numerator.Mul(numerator, pow10(qtyScale))
	denominator := new(big.Int).Mul(big.NewInt(priceTicks), pow10(quoteScale))
	quotient := new(big.Int).Quo(numerator, denominator)
	if !quotient.IsInt64() {
		return 0, fmt.Errorf("fixedpoint: base quantity overflows int64")
	}
	return quotient.Int64(), nil
}

// Rescale converts a non-negative integer between decimal scales, rounding
// half away from zero.
func Rescale(value int64, fromScale uint8, toScale uint8) (int64, error) {
	if value < 0 {
		return 0, fmt.Errorf("fixedpoint: rescale value must not be negative")
	}
	if fromScale > MaxScale || toScale > MaxScale {
		return 0, fmt.Errorf("fixedpoint: scale exceeds %d", MaxScale)
	}
	if fromScale == toScale {
		return value, nil
	}
	number := big.NewInt(value)
	if toScale > fromScale {
		number.Mul(number, pow10(toScale-fromScale))
	} else {
		divisor := pow10(fromScale - toScale)
		quotient := new(big.Int)
		remainder := new(big.Int)
		quotient.QuoRem(number, divisor, remainder)
		if new(big.Int).Lsh(remainder, 1).Cmp(divisor) >= 0 {
			quotient.Add(quotient, big.NewInt(1))
		}
		number = quotient
	}
	if !number.IsInt64() {
		return 0, fmt.Errorf("fixedpoint: rescaled value overflows int64")
	}
	return number.Int64(), nil
}

// AddInt64 returns a+b and rejects signed overflow.
func AddInt64(a, b int64) (int64, error) {
	if b > 0 && a > math.MaxInt64-b {
		return 0, fmt.Errorf("fixedpoint: positive overflow")
	}
	if b < 0 && a < math.MinInt64-b {
		return 0, fmt.Errorf("fixedpoint: negative overflow")
	}
	return a + b, nil
}

func pow10(scale uint8) *big.Int {
	return new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(scale)), nil)
}

func pow10Uint64(power uint8) uint64 {
	value := uint64(1)
	for range power {
		value *= 10
	}
	return value
}

func decimalDigits(value string) bool {
	if value == "" {
		return false
	}
	for _, digit := range value {
		if digit < '0' || digit > '9' {
			return false
		}
	}
	return true
}

func decimalDigitsAllowEmpty(value string) bool {
	return value == "" || decimalDigits(value)
}
