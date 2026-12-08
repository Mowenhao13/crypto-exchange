package marketmodel

import (
	"fmt"
	"strconv"
	"strings"
)

const defaultQuote = "USDT"

type Pair struct {
	Base  string
	Quote string
}

// ParseName accepts both legacy single-asset market names such as ETH and
// explicit instrument names such as AAPL-USDT.
func ParseName(name string) (Pair, error) {
	name = strings.ToUpper(strings.TrimSpace(name))
	if name == "" {
		return Pair{}, fmt.Errorf("market name must not be empty")
	}
	separator := strings.LastIndexByte(name, '-')
	if separator < 0 {
		if err := validateAsset(name); err != nil {
			return Pair{}, err
		}
		return Pair{Base: name, Quote: defaultQuote}, nil
	}
	base, quote := name[:separator], name[separator+1:]
	if err := validateAsset(base); err != nil {
		return Pair{}, err
	}
	if err := validateAsset(quote); err != nil {
		return Pair{}, err
	}
	return Pair{Base: base, Quote: quote}, nil
}

func Name(symbol, quote string) (string, error) {
	symbol = strings.ToUpper(strings.TrimSpace(symbol))
	quote = strings.ToUpper(strings.TrimSpace(quote))
	if err := validateAsset(symbol); err != nil {
		return "", err
	}
	if err := validateAsset(quote); err != nil {
		return "", err
	}
	return symbol + "-" + quote, nil
}

// CanonicalAsset converts a Nasdaq symbol into a stable exchange asset name.
// Nasdaq symbols may contain '+', '=', '-', or '.', which are not valid
// account currency characters. The locate suffix prevents collisions between
// e.g. AAM+ and AAM_.
func CanonicalAsset(symbol string, locate uint16) (string, error) {
	symbol = strings.ToUpper(strings.TrimSpace(symbol))
	if symbol == "" {
		return "", fmt.Errorf("symbol must not be empty")
	}
	var builder strings.Builder
	needsLocate := false
	for _, char := range symbol {
		if (char >= 'A' && char <= 'Z') || (char >= '0' && char <= '9') {
			builder.WriteRune(char)
			continue
		}
		needsLocate = true
		builder.WriteByte('_')
	}
	if needsLocate {
		builder.WriteByte('_')
		builder.WriteString(strconv.FormatUint(uint64(locate), 10))
	}
	value := builder.String()
	if len(value) > 16 {
		value = value[:8] + "_" + strconv.FormatUint(uint64(locate), 10)
	}
	if err := validateAsset(value); err != nil {
		return "", err
	}
	return value, nil
}

func MarketNameForStock(symbol string, locate uint16, quote string) (string, error) {
	asset, err := CanonicalAsset(symbol, locate)
	if err != nil {
		return "", err
	}
	return Name(asset, quote)
}

func validateAsset(value string) error {
	if len(value) < 1 || len(value) > 16 {
		return fmt.Errorf("asset %q must contain 1-16 characters", value)
	}
	for _, char := range value {
		if (char < 'A' || char > 'Z') &&
			(char < '0' || char > '9') &&
			char != '_' {
			return fmt.Errorf("asset %q contains an invalid character", value)
		}
	}
	return nil
}
