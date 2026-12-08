package marketmodel

import (
	"fmt"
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
	parts := strings.SplitN(name, "-", 2)
	if len(parts) == 1 {
		if err := validateAsset(parts[0]); err != nil {
			return Pair{}, err
		}
		return Pair{Base: parts[0], Quote: defaultQuote}, nil
	}
	if err := validateAsset(parts[0]); err != nil {
		return Pair{}, err
	}
	if err := validateAsset(parts[1]); err != nil {
		return Pair{}, err
	}
	return Pair{Base: parts[0], Quote: parts[1]}, nil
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

func validateAsset(value string) error {
	if len(value) < 2 || len(value) > 16 {
		return fmt.Errorf("asset %q must contain 2-16 characters", value)
	}
	for _, char := range value {
		if (char < 'A' || char > 'Z') && (char < '0' || char > '9') {
			return fmt.Errorf("asset %q contains an invalid character", value)
		}
	}
	return nil
}
