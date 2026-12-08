package itch

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestReaderDecodesOrderLifecycle(t *testing.T) {
	frameData := bytes.Join([][]byte{
		frame('R', func(msg []byte) {
			binary.BigEndian.PutUint16(msg[1:3], 7)
			copy(msg[11:19], []byte("AAPL    "))
		}),
		frame('A', func(msg []byte) {
			binary.BigEndian.PutUint16(msg[1:3], 7)
			putTimestamp(msg, 1_000)
			binary.BigEndian.PutUint64(msg[11:19], 42)
			msg[19] = 'B'
			binary.BigEndian.PutUint32(msg[20:24], 100)
			copy(msg[24:32], []byte("AAPL    "))
			binary.BigEndian.PutUint32(msg[32:36], 1234500)
		}),
		frame('E', func(msg []byte) {
			binary.BigEndian.PutUint16(msg[1:3], 7)
			putTimestamp(msg, 2_000)
			binary.BigEndian.PutUint64(msg[11:19], 42)
			binary.BigEndian.PutUint32(msg[19:23], 25)
		}),
		frame('C', func(msg []byte) {
			binary.BigEndian.PutUint16(msg[1:3], 7)
			putTimestamp(msg, 3_000)
			binary.BigEndian.PutUint64(msg[11:19], 42)
			binary.BigEndian.PutUint32(msg[19:23], 10)
			binary.BigEndian.PutUint32(msg[28:32], 1234600)
		}),
		frame('X', func(msg []byte) {
			binary.BigEndian.PutUint16(msg[1:3], 7)
			putTimestamp(msg, 4_000)
			binary.BigEndian.PutUint64(msg[11:19], 42)
			binary.BigEndian.PutUint32(msg[19:23], 5)
		}),
		frame('D', func(msg []byte) {
			binary.BigEndian.PutUint16(msg[1:3], 7)
			putTimestamp(msg, 5_000)
			binary.BigEndian.PutUint64(msg[11:19], 42)
		}),
		frame('U', func(msg []byte) {
			binary.BigEndian.PutUint16(msg[1:3], 7)
			putTimestamp(msg, 6_000)
			binary.BigEndian.PutUint64(msg[11:19], 42)
			binary.BigEndian.PutUint64(msg[19:27], 43)
			binary.BigEndian.PutUint32(msg[27:31], 90)
			binary.BigEndian.PutUint32(msg[31:35], 1235000)
		}),
	}, nil)

	path := filepath.Join(t.TempDir(), "sample.itch")
	if err := os.WriteFile(path, frameData, 0o600); err != nil {
		t.Fatal(err)
	}
	reader, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()

	var messages []Message
	for {
		message, err := reader.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		messages = append(messages, message)
	}
	if len(messages) != 6 {
		t.Fatalf("messages=%d want=6", len(messages))
	}
	if messages[0].Type != MessageAddNoMPID ||
		messages[0].Stock != "AAPL" ||
		messages[0].OrderRef != 42 ||
		messages[0].Shares != 100 ||
		messages[0].Price != 1_234_500 {
		t.Fatalf("unexpected add: %+v", messages[0])
	}
	if messages[1].Type != MessageExecute || messages[1].Shares != 25 {
		t.Fatalf("unexpected execute: %+v", messages[1])
	}
	if messages[2].Type != MessageExecuteAt || messages[2].Price != 1_234_600 {
		t.Fatalf("unexpected execute-at-price: %+v", messages[2])
	}
	if messages[3].Type != MessageCancel || messages[3].Shares != 5 {
		t.Fatalf("unexpected cancel: %+v", messages[3])
	}
	if messages[4].Type != MessageDelete {
		t.Fatalf("unexpected delete: %+v", messages[4])
	}
	if messages[5].Type != MessageReplace ||
		messages[5].NewOrderRef != 43 ||
		messages[5].Shares != 90 ||
		messages[5].Price != 1_235_000 {
		t.Fatalf("unexpected replace: %+v", messages[5])
	}
}

func TestReaderReadsGzip(t *testing.T) {
	frameData := frame('A', func(msg []byte) {
		binary.BigEndian.PutUint16(msg[1:3], 1)
		putTimestamp(msg, 1)
		binary.BigEndian.PutUint64(msg[11:19], 1)
		msg[19] = 'S'
		binary.BigEndian.PutUint32(msg[20:24], 1)
		copy(msg[24:32], []byte("TEST    "))
		binary.BigEndian.PutUint32(msg[32:36], 1)
	})
	var compressed bytes.Buffer
	writer := gzip.NewWriter(&compressed)
	if _, err := writer.Write(frameData); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "sample.txt.gz")
	if err := os.WriteFile(path, compressed.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	reader, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	message, err := reader.Next()
	if err != nil {
		t.Fatal(err)
	}
	if message.Type != MessageAddNoMPID || message.Stock != "TEST" {
		t.Fatalf("unexpected message: %+v", message)
	}
}

func TestReaderRealSourceOptional(t *testing.T) {
	path := os.Getenv("NASDAQ_ITCH_REAL_SOURCE")
	if path == "" {
		t.Skip("set NASDAQ_ITCH_REAL_SOURCE to run against a downloaded ITCH day")
	}
	reader, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	const limit = 100_000
	count := 0
	for count < limit {
		message, err := reader.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if message.Stock == "" || message.TimestampNanos == 0 {
			t.Fatalf("incomplete decoded message: %+v", message)
		}
		count++
	}
	if count < limit {
		t.Fatalf("only decoded %d messages", count)
	}
	t.Logf("decoded %d real ITCH messages", count)
}

func frame(messageType byte, fill func([]byte)) []byte {
	length := 36
	switch messageType {
	case 'R', 'D':
		length = 19
	case 'E':
		length = 27
	case 'C':
		length = 32
	case 'X':
		length = 23
	case 'U':
		length = 35
	}
	message := make([]byte, length)
	message[0] = messageType
	if fill != nil {
		fill(message)
	}
	result := make([]byte, 2+length)
	binary.BigEndian.PutUint16(result[:2], uint16(length))
	copy(result[2:], message)
	return result
}

func putTimestamp(message []byte, value uint64) {
	message[5] = byte(value >> 40)
	message[6] = byte(value >> 32)
	message[7] = byte(value >> 24)
	message[8] = byte(value >> 16)
	message[9] = byte(value >> 8)
	message[10] = byte(value)
}
