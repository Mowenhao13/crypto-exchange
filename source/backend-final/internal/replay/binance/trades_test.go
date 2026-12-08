package binance

import (
	"archive/zip"
	"io"
	"os"
	"path/filepath"
	"testing"
)

const sampleCSV = "1,100.25,2.5,10,12,1700000000000000,True,True\n" +
	"2,100.50,1.0,13,13,1700000001000000,False,True\n"

func TestReaderReadsCSV(t *testing.T) {
	path := filepath.Join(t.TempDir(), "trades.csv")
	if err := os.WriteFile(path, []byte(sampleCSV), 0o600); err != nil {
		t.Fatal(err)
	}

	reader, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()

	first, err := reader.Next()
	if err != nil {
		t.Fatal(err)
	}
	if first.AggTradeID != 1 || first.Price != 10_025_000_000 || first.SourceRow != 1 {
		t.Fatalf("unexpected first trade: %+v", first)
	}
	second, err := reader.Next()
	if err != nil {
		t.Fatal(err)
	}
	if second.BuyerMaker || second.TimestampUS != 1700000001000000 {
		t.Fatalf("unexpected second trade: %+v", second)
	}
}

func TestReaderReadsZip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "trades.zip")
	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	archive := zip.NewWriter(file)
	entry, err := archive.Create("trades.csv")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(entry, sampleCSV); err != nil {
		t.Fatal(err)
	}
	if err := archive.Close(); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}

	reader, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if _, err := reader.Next(); err != nil {
		t.Fatal(err)
	}
}
