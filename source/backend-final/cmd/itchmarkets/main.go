package main

import (
	"bufio"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"sort"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/marketmodel"
	itchreplay "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/replay/itch"
)

func main() {
	var (
		source     string
		output     string
		quote      string
		activeOnly bool
	)
	flag.StringVar(&source, "source", "", "Nasdaq TotalView-ITCH gzip or plain source")
	flag.StringVar(&output, "output", "", "output market list; empty writes stdout")
	flag.StringVar(&quote, "quote", "USDT", "quote asset for generated markets")
	flag.BoolVar(&activeOnly, "active-only", true, "include only symbols with Add Order messages")
	flag.Parse()
	if source == "" {
		fmt.Fprintln(os.Stderr, "-source is required")
		os.Exit(64)
	}

	markets, err := scanMarkets(source, quote, activeOnly)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	writer := io.Writer(os.Stdout)
	if output != "" {
		file, err := os.Create(output)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		defer file.Close()
		writer = file
	}
	buffered := bufio.NewWriter(writer)
	for _, market := range markets {
		if _, err := fmt.Fprintln(buffered, market); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
	if err := buffered.Flush(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Fprintf(os.Stderr, "wrote %d markets\n", len(markets))
}

func scanMarkets(source, quote string, activeOnly bool) ([]string, error) {
	reader, err := itchreplay.Open(source)
	if err != nil {
		return nil, err
	}
	defer reader.Close()

	active := make(map[uint16]struct{})
	for {
		message, err := reader.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		if message.Type == itchreplay.MessageAddNoMPID || message.Type == itchreplay.MessageAddMPID {
			active[message.StockLocate] = struct{}{}
		}
	}

	stocks := reader.Stocks()
	seen := make(map[string]struct{}, len(stocks))
	markets := make([]string, 0, len(stocks))
	for locate, stock := range stocks {
		if activeOnly {
			if _, ok := active[locate]; !ok {
				continue
			}
		}
		market, err := marketmodel.MarketNameForStock(stock, locate, quote)
		if err != nil {
			return nil, fmt.Errorf("market for %q locate=%d: %w", stock, locate, err)
		}
		if _, ok := seen[market]; ok {
			continue
		}
		seen[market] = struct{}{}
		markets = append(markets, market)
	}
	sort.Strings(markets)
	return markets, nil
}
