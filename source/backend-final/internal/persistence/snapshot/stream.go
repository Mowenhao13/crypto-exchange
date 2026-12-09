package snapshot

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
)

const (
	snapshotVersionV4       uint16 = 4
	snapshotHeaderSizeV4    uint16 = 48
	streamTrailerSize              = 40
	streamTrailerMagic      uint32 = 0x54535843
	bundleMagic             uint32 = 0x4c425358
	bundleVersionV2         uint16 = 2
	bundleHeaderSizeV2      uint16 = 20
	bundleTrailerSize              = 24
	bundleTrailerMagic      uint32 = 0x54425358
	defaultStreamBufferSize        = 256 << 10
	defaultStreamChunkSize         = 256 << 10
	maxStreamChunkSize             = 4 << 20
	maxBundleEntries               = 1_000_000
)

var (
	ErrInvalidStream = errors.New("snapshot: invalid stream")
	ErrInvalidBundle = errors.New("snapshot: invalid bundle")
)

// StreamOptions controls bounded streaming encoding and decoding.
type StreamOptions struct {
	BufferSize int
	ChunkSize  int
	Validated  bool
	OnOrder    func(engine.OrderSnapshot) error
}

func (o StreamOptions) normalized() (StreamOptions, error) {
	if o.BufferSize <= 0 {
		o.BufferSize = defaultStreamBufferSize
	}
	if o.BufferSize < 4<<10 || o.BufferSize > 4<<20 {
		return o, fmt.Errorf("snapshot: stream buffer size %d out of range", o.BufferSize)
	}
	if o.ChunkSize <= 0 {
		o.ChunkSize = defaultStreamChunkSize
	}
	if o.ChunkSize < 4<<10 || o.ChunkSize > maxStreamChunkSize {
		return o, fmt.Errorf("snapshot: stream chunk size %d out of range", o.ChunkSize)
	}
	return o, nil
}

// Header is the lightweight identity of one persisted book snapshot.
type Header struct {
	Version        uint16
	Market         string
	PriceScale     uint8
	QtyScale       uint8
	QuoteScale     uint8
	ScaleVersion   uint32
	WALIndex       uint64
	Timestamp      int64
	OrderCountHint uint64
}

// BookSource binds one live orderbook to snapshot metadata.
type BookSource struct {
	Market    string
	WALIndex  uint64
	Timestamp int64
	Book      *engine.Orderbook
	Gate      *sync.Mutex
	Sequence  SequenceSource
}

func validateBookSource(source BookSource) error {
	if source.Market == "" {
		return fmt.Errorf("snapshot: market must not be empty")
	}
	if len(source.Market) > int(^uint16(0)) {
		return fmt.Errorf("snapshot: market is too long")
	}
	if source.Book == nil {
		return fmt.Errorf("snapshot: book must not be nil")
	}
	return nil
}

type countingWriter struct {
	file *os.File
	n    int64
}

func (w *countingWriter) write(data []byte) error {
	if err := writeFull(w.file, data); err != nil {
		return err
	}
	w.n += int64(len(data))
	return nil
}

func appendLevelRecord(buf *[levelHeaderSize]byte, bid bool, limit *engine.BookLevel, orderCount int) {
	if bid {
		buf[0] = 1
	}
	binary.LittleEndian.PutUint64(buf[1:9], uint64(limit.Price))
	binary.LittleEndian.PutUint64(buf[9:17], uint64(limit.TotalVolume))
	binary.LittleEndian.PutUint32(buf[17:21], uint32(orderCount))
}

type v4ChunkWriter struct {
	dst       *countingWriter
	chunkSize int
	buf       []byte
	used      int
	streamCRC uint32
	payload   int64
}

func newV4ChunkWriter(
	dst *countingWriter,
	chunkSize int,
	seed []byte,
	scratch []byte,
) (*v4ChunkWriter, error) {
	buffer := scratch
	frameCapacity := chunkSize + 8
	if cap(buffer) < frameCapacity {
		buffer = make([]byte, frameCapacity)
	} else {
		buffer = buffer[:frameCapacity]
	}
	writer := &v4ChunkWriter{
		dst:       dst,
		chunkSize: chunkSize,
		buf:       buffer,
	}
	writer.streamCRC = crc32.Update(0, crc32.IEEETable, seed)
	return writer, nil
}

func (w *v4ChunkWriter) append(data []byte) error {
	for len(data) > 0 {
		if w.used == w.chunkSize {
			if err := w.flush(); err != nil {
				return err
			}
		}
		n := copy(w.buf[4+w.used:4+w.chunkSize], data)
		w.used += n
		w.payload += int64(n)
		data = data[n:]
	}
	return nil
}

func (w *v4ChunkWriter) flush() error {
	if w.used == 0 {
		return nil
	}
	binary.LittleEndian.PutUint32(w.buf[0:4], uint32(w.used))
	payload := w.buf[4 : 4+w.used]
	chunkCRC := crc32.Update(0, crc32.IEEETable, w.buf[0:4])
	chunkCRC = crc32.Update(chunkCRC, crc32.IEEETable, payload)
	binary.LittleEndian.PutUint32(w.buf[4+w.used:8+w.used], chunkCRC)
	if err := w.dst.write(w.buf[:8+w.used]); err != nil {
		return err
	}
	w.streamCRC = crc32.Update(w.streamCRC, crc32.IEEETable, payload)
	w.used = 0
	return nil
}

func (w *v4ChunkWriter) finish(
	askLevels uint64,
	bidLevels uint64,
	orders uint64,
) error {
	if err := w.flush(); err != nil {
		return err
	}
	var eof [4]byte
	if err := w.dst.write(eof[:]); err != nil {
		return err
	}

	var trailer [streamTrailerSize]byte
	binary.LittleEndian.PutUint32(trailer[0:4], streamTrailerMagic)
	binary.LittleEndian.PutUint64(trailer[4:12], askLevels)
	binary.LittleEndian.PutUint64(trailer[12:20], bidLevels)
	binary.LittleEndian.PutUint64(trailer[20:28], orders)
	binary.LittleEndian.PutUint64(trailer[28:36], uint64(w.payload))
	streamCRC := crc32.Update(w.streamCRC, crc32.IEEETable, trailer[:36])
	binary.LittleEndian.PutUint32(trailer[36:40], streamCRC)
	if err := w.dst.write(trailer[:]); err != nil {
		return err
	}
	w.streamCRC = streamCRC
	return nil
}

func writeV4BookStream(
	ctx context.Context,
	out *countingWriter,
	source BookSource,
	options StreamOptions,
	scratch []byte,
) (int64, uint32, error) {
	source, release, err := lockBookSource(source)
	if err != nil {
		return 0, 0, err
	}
	defer release()
	return writeV4BookStreamLocked(ctx, out, source, options, scratch)
}

func lockBookSource(source BookSource) (BookSource, func(), error) {
	if err := validateBookSource(source); err != nil {
		return BookSource{}, nil, err
	}
	if source.Gate != nil {
		source.Gate.Lock()
	}
	release := func() {
		if source.Gate != nil {
			source.Gate.Unlock()
		}
	}
	if source.Sequence != nil {
		index, err := source.Sequence.LastIndex()
		if err != nil {
			release()
			return BookSource{}, nil, fmt.Errorf(
				"snapshot: read WAL index for %s: %w",
				source.Market,
				err,
			)
		}
		source.WALIndex = index
	}
	return source, release, nil
}

func writeV4BookStreamLocked(
	ctx context.Context,
	out *countingWriter,
	source BookSource,
	options StreamOptions,
	scratch []byte,
) (int64, uint32, error) {
	start := out.n
	var (
		chunks       *v4ChunkWriter
		expectedAsk  int
		expectedBid  int
		expectedOrds int
		actualAsk    int
		actualBid    int
		actualOrds   int
	)

	err := source.Book.VisitBook(
		ctx,
		func(meta engine.BookMeta) error {
			rules := source.Book.MarketRules()
			if err := rules.Validate(); err != nil {
				return err
			}
			var header [snapshotHeaderSizeV4]byte
			binary.LittleEndian.PutUint32(header[0:4], snapshotMagic)
			binary.LittleEndian.PutUint16(header[4:6], snapshotVersionV4)
			binary.LittleEndian.PutUint16(header[6:8], snapshotHeaderSizeV4)
			binary.LittleEndian.PutUint16(header[10:12], uint16(len(source.Market)))
			header[12] = rules.PriceScale
			header[13] = rules.QtyScale
			header[14] = rules.QuoteScale
			binary.LittleEndian.PutUint32(header[16:20], rules.ScaleVersion)
			binary.LittleEndian.PutUint64(header[20:28], source.WALIndex)
			binary.LittleEndian.PutUint64(header[28:36], uint64(source.Timestamp))
			binary.LittleEndian.PutUint64(header[36:44], uint64(meta.ActiveOrders))
			headerCRC := crc32.Update(0, crc32.IEEETable, header[:44])
			headerCRC = crc32.Update(headerCRC, crc32.IEEETable, []byte(source.Market))
			binary.LittleEndian.PutUint32(header[44:48], headerCRC)

			if err := out.write(header[:]); err != nil {
				return err
			}
			if err := out.write([]byte(source.Market)); err != nil {
				return err
			}
			seed := make([]byte, 0, 44+len(source.Market))
			seed = append(seed, header[:44]...)
			seed = append(seed, source.Market...)
			var err error
			chunks, err = newV4ChunkWriter(out, options.ChunkSize, seed, scratch)
			if err != nil {
				return err
			}
			expectedAsk = meta.AskLevels
			expectedBid = meta.BidLevels
			expectedOrds = meta.ActiveOrders
			return nil
		},
		func(bid bool, price engine.PriceTicks, totalVolume engine.QtyLots, orderCount int) error {
			level := engine.BookLevel{
				Price:       price,
				TotalVolume: totalVolume,
			}
			var encoded [levelHeaderSize]byte
			appendLevelRecord(&encoded, bid, &level, orderCount)
			if bid {
				actualBid++
			} else {
				actualAsk++
			}
			return chunks.append(encoded[:])
		},
		func(order engine.OrderSnapshot) error {
			var encoded [orderRecordSize]byte
			encodeOrderRecord(encoded[:], order)
			actualOrds++
			return chunks.append(encoded[:])
		},
	)
	if err != nil {
		return 0, 0, err
	}
	if chunks == nil {
		return 0, 0, fmt.Errorf("snapshot: V4 stream did not initialize")
	}
	if actualAsk != expectedAsk || actualBid != expectedBid || actualOrds != expectedOrds {
		return 0, 0, fmt.Errorf(
			"snapshot: V4 streamed counts ask=%d/%d bid=%d/%d orders=%d/%d",
			actualAsk,
			expectedAsk,
			actualBid,
			expectedBid,
			actualOrds,
			expectedOrds,
		)
	}
	if err := chunks.finish(uint64(actualAsk), uint64(actualBid), uint64(actualOrds)); err != nil {
		return 0, 0, err
	}
	return out.n - start, chunks.streamCRC, nil
}

func writeBundleHeaderV2(out *countingWriter, entries int) (uint32, error) {
	var header [bundleHeaderSizeV2]byte
	binary.LittleEndian.PutUint32(header[0:4], bundleMagic)
	binary.LittleEndian.PutUint16(header[4:6], bundleVersionV2)
	binary.LittleEndian.PutUint16(header[6:8], bundleHeaderSizeV2)
	binary.LittleEndian.PutUint32(header[8:12], uint32(entries))
	binary.LittleEndian.PutUint32(header[16:20], crc32.ChecksumIEEE(header[:16]))
	if err := out.write(header[:]); err != nil {
		return 0, err
	}
	return crc32.ChecksumIEEE(header[:]), nil
}

func writeBundleV2(
	ctx context.Context,
	path string,
	sources []BookSource,
	options StreamOptions,
) ([]Header, int64, error) {
	if path == "" {
		return nil, 0, fmt.Errorf("snapshot: bundle path must not be empty")
	}
	if len(sources) > maxBundleEntries {
		return nil, 0, fmt.Errorf("snapshot: too many bundle entries: %d", len(sources))
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, 0, fmt.Errorf("snapshot: create bundle directory: %w", err)
	}

	tempPath := path + ".tmp"
	file, err := os.OpenFile(tempPath, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o600)
	if err != nil {
		return nil, 0, fmt.Errorf("snapshot: create bundle temp file: %w", err)
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = file.Close()
			_ = os.Remove(tempPath)
		}
	}()

	out := &countingWriter{file: file}
	bundleCRC, err := writeBundleHeaderV2(out, len(sources))
	if err != nil {
		return nil, 0, fmt.Errorf("snapshot: write bundle header: %w", err)
	}
	entriesStart := out.n
	entryCRCs := make([]uint32, 0, len(sources))
	headers := make([]Header, 0, len(sources))
	scratch := make([]byte, options.ChunkSize+8)
	for _, source := range sources {
		prepared, release, err := lockBookSource(source)
		if err != nil {
			return nil, 0, fmt.Errorf("snapshot: write bundle market=%s: %w", source.Market, err)
		}
		rules := prepared.Book.MarketRules()
		headers = append(headers, Header{
			Version:      snapshotVersionV4,
			Market:       prepared.Market,
			PriceScale:   rules.PriceScale,
			QtyScale:     rules.QtyScale,
			QuoteScale:   rules.QuoteScale,
			ScaleVersion: rules.ScaleVersion,
			WALIndex:     prepared.WALIndex,
			Timestamp:    prepared.Timestamp,
		})
		_, streamCRC, err := writeV4BookStreamLocked(ctx, out, prepared, options, scratch)
		release()
		if err != nil {
			return nil, 0, fmt.Errorf("snapshot: write bundle market=%s: %w", source.Market, err)
		}
		entryCRCs = append(entryCRCs, streamCRC)
		var crcBytes [4]byte
		binary.LittleEndian.PutUint32(crcBytes[:], streamCRC)
		bundleCRC = crc32.Update(bundleCRC, crc32.IEEETable, crcBytes[:])
	}
	entriesBytes := out.n - entriesStart

	var trailer [bundleTrailerSize]byte
	binary.LittleEndian.PutUint32(trailer[0:4], bundleTrailerMagic)
	binary.LittleEndian.PutUint32(trailer[4:8], uint32(len(sources)))
	binary.LittleEndian.PutUint64(trailer[8:16], uint64(entriesBytes))
	bundleCRC = crc32.Update(bundleCRC, crc32.IEEETable, trailer[:20])
	binary.LittleEndian.PutUint32(trailer[20:24], bundleCRC)
	if err := out.write(trailer[:]); err != nil {
		return nil, 0, fmt.Errorf("snapshot: write bundle trailer: %w", err)
	}

	if err := file.Sync(); err != nil {
		return nil, 0, fmt.Errorf("snapshot: sync bundle: %w", err)
	}
	if err := file.Close(); err != nil {
		return nil, 0, fmt.Errorf("snapshot: close bundle: %w", err)
	}
	if err := os.Rename(tempPath, path); err != nil {
		return nil, 0, fmt.Errorf("snapshot: publish bundle: %w", err)
	}
	if err := syncDirectory(filepath.Dir(path)); err != nil {
		return nil, 0, err
	}
	cleanup = false
	return headers, out.n, nil
}

// WriteBundleStream writes V4 book streams in a forward-only Bundle V2.
func WriteBundleStream(
	ctx context.Context,
	path string,
	sources []BookSource,
	options StreamOptions,
) (int64, error) {
	normalized, err := options.normalized()
	if err != nil {
		return 0, err
	}
	_, written, err := writeBundleV2(ctx, path, sources, normalized)
	return written, err
}

// WriteBundleStreamWithHeaders is the sharded-snapshot variant that returns
// the per-market checkpoint metadata published in the bundle.
func WriteBundleStreamWithHeaders(
	ctx context.Context,
	path string,
	sources []BookSource,
	options StreamOptions,
) ([]Header, int64, error) {
	normalized, err := options.normalized()
	if err != nil {
		return nil, 0, err
	}
	return writeBundleV2(ctx, path, sources, normalized)
}

// EncodeBookStreamV4 writes one forward-only V4 stream to w.
func EncodeBookStreamV4(
	ctx context.Context,
	w io.Writer,
	source BookSource,
	options StreamOptions,
) (int64, uint32, error) {
	normalized, err := options.normalized()
	if err != nil {
		return 0, 0, err
	}
	file, ok := w.(*os.File)
	if !ok {
		return 0, 0, fmt.Errorf("snapshot: V4 streaming encoder requires *os.File")
	}
	out := &countingWriter{file: file}
	return writeV4BookStream(ctx, out, source, normalized, nil)
}
