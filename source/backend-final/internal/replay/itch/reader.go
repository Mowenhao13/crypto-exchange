package itch

import (
	"bufio"
	"compress/gzip"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
)

type MessageType byte

const (
	MessageAddNoMPID MessageType = 'A'
	MessageAddMPID   MessageType = 'F'
	MessageExecute   MessageType = 'E'
	MessageExecuteAt MessageType = 'C'
	MessageCancel    MessageType = 'X'
	MessageDelete    MessageType = 'D'
	MessageReplace   MessageType = 'U'
)

var (
	ErrInvalidMessage = errors.New("itch: invalid message")
	ErrInvalidLength  = errors.New("itch: invalid frame length")
)

// Message contains the ITCH fields needed by the replay adapter. Prices remain
// in Nasdaq's four-decimal fixed-point units; the loader maps them to exchange
// ticks.
type Message struct {
	Type           MessageType
	StockLocate    uint16
	TimestampNanos uint64
	Stock          string
	OrderRef       uint64
	NewOrderRef    uint64
	Side           byte
	Shares         uint32
	Price          uint32
}

// Reader decodes Nasdaq TotalView-ITCH 5.0 length-prefixed messages from a
// plain or gzip-compressed file. Unsupported messages are consumed and skipped.
type Reader struct {
	file    *os.File
	gzip    *gzip.Reader
	reader  *bufio.Reader
	buffer  []byte
	stocks  map[uint16]string
	records uint64
}

func Open(path string) (*Reader, error) {
	if path == "" {
		return nil, fmt.Errorf("itch: source path is empty")
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	readCloser := io.Reader(file)
	var gzipReader *gzip.Reader
	peek := bufio.NewReader(file)
	magic, peekErr := peek.Peek(2)
	if peekErr != nil && !errors.Is(peekErr, io.EOF) {
		_ = file.Close()
		return nil, fmt.Errorf("itch: inspect source: %w", peekErr)
	}
	if len(magic) == 2 && magic[0] == 0x1f && magic[1] == 0x8b {
		if _, err := file.Seek(0, io.SeekStart); err != nil {
			_ = file.Close()
			return nil, fmt.Errorf("itch: rewind gzip source: %w", err)
		}
		gzipReader, err = gzip.NewReader(file)
		if err != nil {
			_ = file.Close()
			return nil, fmt.Errorf("itch: open gzip source: %w", err)
		}
		readCloser = gzipReader
	} else if _, err := file.Seek(0, io.SeekStart); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("itch: rewind source: %w", err)
	}
	return &Reader{
		file:   file,
		gzip:   gzipReader,
		reader: bufio.NewReaderSize(readCloser, 1<<20),
		stocks: make(map[uint16]string, 16_384),
	}, nil
}

func (r *Reader) Close() error {
	if r == nil {
		return nil
	}
	var result error
	if r.gzip != nil {
		if err := r.gzip.Close(); err != nil {
			result = err
		}
	}
	if r.file != nil {
		if err := r.file.Close(); err != nil && result == nil {
			result = err
		}
	}
	return result
}

func (r *Reader) Records() uint64 {
	if r == nil {
		return 0
	}
	return r.records
}

func (r *Reader) Stocks() map[uint16]string {
	if r == nil {
		return nil
	}
	stocks := make(map[uint16]string, len(r.stocks))
	for locate, stock := range r.stocks {
		stocks[locate] = stock
	}
	return stocks
}

func (r *Reader) Next() (Message, error) {
	for {
		_, message, ok, err := r.NextRaw()
		if err != nil {
			return Message{}, err
		}
		if ok {
			return message, nil
		}
	}
}

// NextRaw returns the current frame payload and decoded message. The frame is
// valid until the next read. Unsupported frames return ok=false with the raw
// payload retained for offline routing/splitting.
func (r *Reader) NextRaw() ([]byte, Message, bool, error) {
	if r == nil || r.reader == nil {
		return nil, Message{}, false, io.EOF
	}
	var sizeBytes [2]byte
	if _, err := io.ReadFull(r.reader, sizeBytes[:]); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, Message{}, false, io.EOF
		}
		if errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, Message{}, false, fmt.Errorf("%w: truncated length", ErrInvalidLength)
		}
		return nil, Message{}, false, err
	}
	size := int(binary.BigEndian.Uint16(sizeBytes[:]))
	if size < 1 {
		return nil, Message{}, false, ErrInvalidLength
	}
	if cap(r.buffer) < size {
		r.buffer = make([]byte, size)
	} else {
		r.buffer = r.buffer[:size]
	}
	if _, err := io.ReadFull(r.reader, r.buffer); err != nil {
		return nil, Message{}, false, fmt.Errorf("%w: truncated frame: %v", ErrInvalidLength, err)
	}
	r.records++
	message, ok, err := r.decode(r.buffer)
	if err != nil {
		return nil, Message{}, false, err
	}
	return r.buffer, message, ok, nil
}

func (r *Reader) decode(frame []byte) (Message, bool, error) {
	if len(frame) < 1 {
		return Message{}, false, ErrInvalidMessage
	}
	messageType := MessageType(frame[0])
	switch messageType {
	case MessageAddNoMPID, MessageAddMPID:
		if len(frame) < 36 {
			return Message{}, false, fmt.Errorf("%w: add frame length %d", ErrInvalidMessage, len(frame))
		}
		locate := binary.BigEndian.Uint16(frame[1:3])
		stock := r.stockForLocate(locate, frame[24:32])
		return Message{
			Type:           messageType,
			StockLocate:    locate,
			TimestampNanos: uint48(frame[5:11]),
			Stock:          stock,
			OrderRef:       binary.BigEndian.Uint64(frame[11:19]),
			Side:           frame[19],
			Shares:         binary.BigEndian.Uint32(frame[20:24]),
			Price:          binary.BigEndian.Uint32(frame[32:36]),
		}, true, nil
	case MessageExecute, MessageExecuteAt:
		if len(frame) < 27 {
			return Message{}, false, fmt.Errorf("%w: execute frame length %d", ErrInvalidMessage, len(frame))
		}
		message := Message{
			Type:           messageType,
			StockLocate:    binary.BigEndian.Uint16(frame[1:3]),
			TimestampNanos: uint48(frame[5:11]),
			OrderRef:       binary.BigEndian.Uint64(frame[11:19]),
			Shares:         binary.BigEndian.Uint32(frame[19:23]),
		}
		message.Stock = r.stockForLocate(message.StockLocate, nil)
		if messageType == MessageExecuteAt && len(frame) >= 32 {
			message.Price = binary.BigEndian.Uint32(frame[28:32])
		}
		return message, true, nil
	case MessageCancel:
		if len(frame) < 23 {
			return Message{}, false, fmt.Errorf("%w: cancel frame length %d", ErrInvalidMessage, len(frame))
		}
		locate := binary.BigEndian.Uint16(frame[1:3])
		return Message{
			Type:           messageType,
			StockLocate:    locate,
			TimestampNanos: uint48(frame[5:11]),
			Stock:          r.stockForLocate(locate, nil),
			OrderRef:       binary.BigEndian.Uint64(frame[11:19]),
			Shares:         binary.BigEndian.Uint32(frame[19:23]),
		}, true, nil
	case MessageDelete:
		if len(frame) < 19 {
			return Message{}, false, fmt.Errorf("%w: delete frame length %d", ErrInvalidMessage, len(frame))
		}
		locate := binary.BigEndian.Uint16(frame[1:3])
		return Message{
			Type:           messageType,
			StockLocate:    locate,
			TimestampNanos: uint48(frame[5:11]),
			Stock:          r.stockForLocate(locate, nil),
			OrderRef:       binary.BigEndian.Uint64(frame[11:19]),
		}, true, nil
	case MessageReplace:
		if len(frame) < 35 {
			return Message{}, false, fmt.Errorf("%w: replace frame length %d", ErrInvalidMessage, len(frame))
		}
		locate := binary.BigEndian.Uint16(frame[1:3])
		return Message{
			Type:           messageType,
			StockLocate:    locate,
			TimestampNanos: uint48(frame[5:11]),
			Stock:          r.stockForLocate(locate, nil),
			OrderRef:       binary.BigEndian.Uint64(frame[11:19]),
			NewOrderRef:    binary.BigEndian.Uint64(frame[19:27]),
			Shares:         binary.BigEndian.Uint32(frame[27:31]),
			Price:          binary.BigEndian.Uint32(frame[31:35]),
		}, true, nil
	default:
		if messageType == 'R' && len(frame) >= 19 {
			locate := binary.BigEndian.Uint16(frame[1:3])
			r.stocks[locate] = trimStock(frame[11:19])
		}
		return Message{}, false, nil
	}
}

func (r *Reader) stockForLocate(locate uint16, raw []byte) string {
	if stock, ok := r.stocks[locate]; ok {
		return stock
	}
	if len(raw) > 0 {
		stock := trimStock(raw)
		r.stocks[locate] = stock
		return stock
	}
	return ""
}

func trimStock(raw []byte) string {
	for len(raw) > 0 && raw[len(raw)-1] == ' ' {
		raw = raw[:len(raw)-1]
	}
	return string(raw)
}

func uint48(raw []byte) uint64 {
	return uint64(raw[0])<<40 |
		uint64(raw[1])<<32 |
		uint64(raw[2])<<24 |
		uint64(raw[3])<<16 |
		uint64(raw[4])<<8 |
		uint64(raw[5])
}
