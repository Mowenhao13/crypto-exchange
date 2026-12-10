package main

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	itchreplay "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/replay/itch"
	itchpartition "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/replay/partition"
)

func TestSplitPreservesPerPartitionOrderAndDuplicatesDirectory(t *testing.T) {
	source := filepath.Join(t.TempDir(), "source.itch")
	data := append(
		append(
			itchFrame('R', 19, func(frame []byte) {
				binary.BigEndian.PutUint16(frame[1:3], 1)
				copy(frame[11:19], []byte("AAPL    "))
			}),
			itchFrame('R', 19, func(frame []byte) {
				binary.BigEndian.PutUint16(frame[1:3], 2)
				copy(frame[11:19], []byte("MSFT    "))
			})...,
		),
		addFrame(1, "AAPL", 1, 100)...,
	)
	data = append(data, addFrame(2, "MSFT", 2, 200)...)
	data = append(data, deleteFrame(1, 3)...)
	if err := os.WriteFile(source, data, 0o600); err != nil {
		t.Fatal(err)
	}
	planPath := filepath.Join(t.TempDir(), "plan.json")
	plan := itchpartition.Plan{
		Version:        itchpartition.PlanVersion,
		Source:         source,
		Strategy:       itchpartition.Strategy,
		PartitionCount: 2,
		CPUs:           []int{0, 1},
		Partitions: []itchpartition.Spec{
			{ID: 0, CPU: 0, Stocks: []itchpartition.StockSpec{{StockLocate: 1, Stock: "AAPL", Market: "AAPL-USDT"}}},
			{ID: 1, CPU: 1, Stocks: []itchpartition.StockSpec{{StockLocate: 2, Stock: "MSFT", Market: "MSFT-USDT"}}},
		},
	}
	if err := itchpartition.Write(planPath, plan); err != nil {
		t.Fatal(err)
	}

	output := filepath.Join(t.TempDir(), "split")
	if err := split(source, planPath, output); err != nil {
		t.Fatal(err)
	}
	assertPartitionMessages(t, filepath.Join(output, itchpartition.ChunkFilename(0)), []string{"AAPL", "AAPL"})
	assertPartitionMessages(t, filepath.Join(output, itchpartition.ChunkFilename(1)), []string{"MSFT"})

	contents, err := os.ReadFile(filepath.Join(output, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	var metadata manifest
	if err := json.Unmarshal(contents, &metadata); err != nil {
		t.Fatal(err)
	}
	if metadata.PartitionCount != 2 ||
		len(metadata.Partitions) != 2 ||
		metadata.Partitions[0] != 2 ||
		metadata.Partitions[1] != 1 {
		t.Fatalf("manifest=%+v", metadata)
	}
}

func assertPartitionMessages(t *testing.T, path string, want []string) {
	t.Helper()
	reader, err := itchreplay.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	var got []string
	for {
		message, err := reader.Next()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			t.Fatal(err)
		}
		got = append(got, message.Stock)
	}
	if len(got) != len(want) {
		t.Fatalf("messages=%v want=%v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("messages=%v want=%v", got, want)
		}
	}
}

func addFrame(locate uint16, stock string, timestamp uint64, reference uint64) []byte {
	return itchFrame('A', 36, func(frame []byte) {
		binary.BigEndian.PutUint16(frame[1:3], locate)
		putTimestamp(frame, timestamp)
		binary.BigEndian.PutUint64(frame[11:19], reference)
		frame[19] = 'B'
		binary.BigEndian.PutUint32(frame[20:24], 10)
		copy(frame[24:32], []byte(stock+"    "))
		binary.BigEndian.PutUint32(frame[32:36], 1_000_000)
	})
}

func deleteFrame(locate uint16, timestamp uint64) []byte {
	return itchFrame('D', 19, func(frame []byte) {
		binary.BigEndian.PutUint16(frame[1:3], locate)
		putTimestamp(frame, timestamp)
		binary.BigEndian.PutUint64(frame[11:19], 1)
	})
}

func itchFrame(messageType byte, length int, fill func([]byte)) []byte {
	message := make([]byte, length)
	message[0] = messageType
	fill(message)
	frame := make([]byte, 2+length)
	binary.BigEndian.PutUint16(frame[:2], uint16(length))
	copy(frame[2:], message)
	return frame
}

func putTimestamp(frame []byte, timestamp uint64) {
	for index := 0; index < 6; index++ {
		frame[5+index] = byte(timestamp >> uint(40-8*index))
	}
}
