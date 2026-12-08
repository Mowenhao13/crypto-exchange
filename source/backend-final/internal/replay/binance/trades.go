package binance

import (
	"archive/zip"
	"bufio"
	"encoding/csv"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/fixedpoint"
)

type Trade struct {
	AggTradeID   uint64
	Price        engine.PriceTicks
	Quantity     engine.QtyLots
	FirstTradeID uint64
	LastTradeID  uint64
	TimestampUS  int64
	BuyerMaker   bool
	BestMatch    bool
	SourceRow    uint64
}

type Reader struct {
	zipReader *zip.ReadCloser
	file      io.ReadCloser
	csv       *csv.Reader
	row       uint64
}

func Open(path string) (*Reader, error) {
	path = strings.TrimSpace(path)
	if path == "" {
		return nil, fmt.Errorf("binance: source path must not be empty")
	}

	if strings.EqualFold(filepath.Ext(path), ".zip") {
		archive, err := zip.OpenReader(path)
		if err != nil {
			return nil, fmt.Errorf("binance: open zip %s: %w", path, err)
		}
		for _, entry := range archive.File {
			if entry.FileInfo().IsDir() || !strings.EqualFold(filepath.Ext(entry.Name), ".csv") {
				continue
			}
			file, err := entry.Open()
			if err != nil {
				_ = archive.Close()
				return nil, fmt.Errorf("binance: open %s in %s: %w", entry.Name, path, err)
			}
			return newReader(file, archive), nil
		}
		_ = archive.Close()
		return nil, fmt.Errorf("binance: zip %s contains no CSV file", path)
	}

	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("binance: open %s: %w", path, err)
	}
	return newReader(file, nil), nil
}

func newReader(file io.ReadCloser, archive *zip.ReadCloser) *Reader {
	reader := csv.NewReader(bufio.NewReaderSize(file, 256<<10))
	reader.ReuseRecord = true
	reader.FieldsPerRecord = 8
	return &Reader{
		zipReader: archive,
		file:      file,
		csv:       reader,
	}
}

func (r *Reader) Next() (Trade, error) {
	record, err := r.csv.Read()
	if err != nil {
		return Trade{}, err
	}
	r.row++
	if len(record) != 8 {
		return Trade{}, fmt.Errorf("binance: row %d has %d columns, want 8", r.row, len(record))
	}

	aggTradeID, err := strconv.ParseUint(record[0], 10, 64)
	if err != nil {
		return Trade{}, fmt.Errorf("binance: row %d aggregate trade ID: %w", r.row, err)
	}
	price, err := fixedpoint.ParseInt64(record[1], 8)
	if err != nil || price <= 0 {
		return Trade{}, fmt.Errorf("binance: row %d price %q is invalid", r.row, record[1])
	}
	quantity, err := fixedpoint.ParseInt64(record[2], 8)
	if err != nil || quantity <= 0 {
		return Trade{}, fmt.Errorf("binance: row %d quantity %q is invalid", r.row, record[2])
	}
	firstTradeID, err := strconv.ParseUint(record[3], 10, 64)
	if err != nil {
		return Trade{}, fmt.Errorf("binance: row %d first trade ID: %w", r.row, err)
	}
	lastTradeID, err := strconv.ParseUint(record[4], 10, 64)
	if err != nil {
		return Trade{}, fmt.Errorf("binance: row %d last trade ID: %w", r.row, err)
	}
	timestampUS, err := strconv.ParseInt(record[5], 10, 64)
	if err != nil || timestampUS <= 0 {
		return Trade{}, fmt.Errorf("binance: row %d timestamp %q is invalid", r.row, record[5])
	}
	buyerMaker, err := strconv.ParseBool(record[6])
	if err != nil {
		return Trade{}, fmt.Errorf("binance: row %d buyer maker: %w", r.row, err)
	}
	bestMatch, err := strconv.ParseBool(record[7])
	if err != nil {
		return Trade{}, fmt.Errorf("binance: row %d best match: %w", r.row, err)
	}

	return Trade{
		AggTradeID:   aggTradeID,
		Price:        engine.PriceTicks(price),
		Quantity:     engine.QtyLots(quantity),
		FirstTradeID: firstTradeID,
		LastTradeID:  lastTradeID,
		TimestampUS:  timestampUS,
		BuyerMaker:   buyerMaker,
		BestMatch:    bestMatch,
		SourceRow:    r.row,
	}, nil
}

func (r *Reader) Close() error {
	var closeErr error
	if r.file != nil {
		closeErr = r.file.Close()
		r.file = nil
	}
	if r.zipReader != nil {
		if err := r.zipReader.Close(); closeErr == nil {
			closeErr = err
		}
		r.zipReader = nil
	}
	return closeErr
}
