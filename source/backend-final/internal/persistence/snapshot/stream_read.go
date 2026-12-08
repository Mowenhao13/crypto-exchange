package snapshot

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
)

type countingReader struct {
	src io.Reader
	n   int64
}

func (r *countingReader) Read(p []byte) (int, error) {
	n, err := r.src.Read(p)
	r.n += int64(n)
	return n, err
}

type snapshotPrefix struct {
	header Header
	raw    []byte
}

func inspectSnapshotPrefix(src io.Reader) (snapshotPrefix, error) {
	var headerRaw [snapshotHeaderSizeV4]byte
	if _, err := io.ReadFull(src, headerRaw[:]); err != nil {
		return snapshotPrefix{}, fmt.Errorf("%w: V4 header: %v", ErrInvalidStream, err)
	}
	if binary.LittleEndian.Uint32(headerRaw[0:4]) != snapshotMagic {
		return snapshotPrefix{}, fmt.Errorf("%w: snapshot magic mismatch", ErrInvalidStream)
	}
	if binary.LittleEndian.Uint16(headerRaw[4:6]) != snapshotVersionV4 {
		return snapshotPrefix{}, fmt.Errorf("%w: unsupported snapshot version", ErrInvalidStream)
	}
	if binary.LittleEndian.Uint16(headerRaw[6:8]) != snapshotHeaderSizeV4 {
		return snapshotPrefix{}, fmt.Errorf("%w: V4 header size mismatch", ErrInvalidStream)
	}
	if binary.LittleEndian.Uint16(headerRaw[8:10]) != 0 {
		return snapshotPrefix{}, fmt.Errorf("%w: unsupported V4 flags", ErrInvalidStream)
	}
	marketLen := int(binary.LittleEndian.Uint16(headerRaw[10:12]))
	if marketLen == 0 {
		return snapshotPrefix{}, fmt.Errorf("%w: invalid market length", ErrInvalidStream)
	}
	market := make([]byte, marketLen)
	if _, err := io.ReadFull(src, market); err != nil {
		return snapshotPrefix{}, fmt.Errorf("%w: V4 market: %v", ErrInvalidStream, err)
	}
	headerCRC := crc32.Update(0, crc32.IEEETable, headerRaw[:44])
	headerCRC = crc32.Update(headerCRC, crc32.IEEETable, market)
	if binary.LittleEndian.Uint32(headerRaw[44:48]) != headerCRC {
		return snapshotPrefix{}, fmt.Errorf("%w: V4 header checksum mismatch", ErrInvalidStream)
	}
	raw := make([]byte, 0, len(headerRaw)+len(market))
	raw = append(raw, headerRaw[:]...)
	raw = append(raw, market...)
	return snapshotPrefix{
		header: Header{
			Version:        snapshotVersionV4,
			Market:         string(market),
			PriceScale:     headerRaw[12],
			QtyScale:       headerRaw[13],
			QuoteScale:     headerRaw[14],
			ScaleVersion:   binary.LittleEndian.Uint32(headerRaw[16:20]),
			WALIndex:       binary.LittleEndian.Uint64(headerRaw[20:28]),
			Timestamp:      int64(binary.LittleEndian.Uint64(headerRaw[28:36])),
			OrderCountHint: binary.LittleEndian.Uint64(headerRaw[36:44]),
		},
		raw: raw,
	}, nil
}

type v4ChunkReader struct {
	src       io.Reader
	maxChunk  int
	buf       []byte
	scratch   *[]byte
	remaining int
	eof       bool
	streamCRC uint32
	payload   int64
}

func newV4ChunkReader(
	src io.Reader,
	maxChunk int,
	seed []byte,
	scratch *[]byte,
) *v4ChunkReader {
	return &v4ChunkReader{
		src:       src,
		maxChunk:  maxChunk,
		streamCRC: crc32.Update(0, crc32.IEEETable, seed),
		scratch:   scratch,
	}
}

func (r *v4ChunkReader) nextChunk() error {
	var length [4]byte
	if _, err := io.ReadFull(r.src, length[:]); err != nil {
		return fmt.Errorf("%w: V4 chunk length: %v", ErrInvalidStream, err)
	}
	chunkLen := int(binary.LittleEndian.Uint32(length[:]))
	if chunkLen == 0 {
		r.eof = true
		return nil
	}
	if chunkLen < 2 || chunkLen > r.maxChunk {
		return fmt.Errorf("%w: V4 chunk length %d", ErrInvalidStream, chunkLen)
	}
	r.ensureBuffer(chunkLen + 8)
	copy(r.buf[0:4], length[:])
	if _, err := io.ReadFull(r.src, r.buf[4:chunkLen+8]); err != nil {
		return fmt.Errorf("%w: V4 chunk body: %v", ErrInvalidStream, err)
	}
	chunkCRC := crc32.Update(0, crc32.IEEETable, length[:])
	chunkCRC = crc32.Update(chunkCRC, crc32.IEEETable, r.buf[4:4+chunkLen])
	if chunkCRC != binary.LittleEndian.Uint32(r.buf[4+chunkLen:8+chunkLen]) {
		return fmt.Errorf("%w: V4 chunk checksum mismatch", ErrInvalidStream)
	}
	r.remaining = chunkLen
	return nil
}

func (r *v4ChunkReader) ensureBuffer(size int) {
	if r.scratch != nil && cap(*r.scratch) >= size {
		r.buf = (*r.scratch)[:size]
		return
	}
	r.buf = make([]byte, size)
	if r.scratch != nil {
		*r.scratch = r.buf
	}
}

func (r *v4ChunkReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	for r.remaining == 0 {
		if r.eof {
			return 0, io.EOF
		}
		if err := r.nextChunk(); err != nil {
			return 0, err
		}
	}
	n := len(p)
	if n > r.remaining {
		n = r.remaining
	}
	offset := 4 + (len(r.buf) - 8 - r.remaining)
	copy(p, r.buf[offset:offset+n])
	r.remaining -= n
	r.payload += int64(n)
	r.streamCRC = crc32.Update(r.streamCRC, crc32.IEEETable, p[:n])
	return n, nil
}

func readFullAllowEOF(r io.Reader, dst []byte) (bool, error) {
	n, err := io.ReadFull(r, dst)
	if errors.Is(err, io.EOF) && n == 0 {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	return false, nil
}

func parseLevelRecord(encoded []byte) (bool, engine.PriceTicks, engine.QtyLots, int, error) {
	if len(encoded) != levelHeaderSize {
		return false, 0, 0, 0, fmt.Errorf("%w: level size", ErrInvalidStream)
	}
	side := encoded[0]
	if side > 1 {
		return false, 0, 0, 0, fmt.Errorf("%w: level side %d", ErrInvalidStream, side)
	}
	price := engine.PriceTicks(int64(binary.LittleEndian.Uint64(encoded[1:9])))
	totalVolume := engine.QtyLots(int64(binary.LittleEndian.Uint64(encoded[9:17])))
	orderCount := int(binary.LittleEndian.Uint32(encoded[17:21]))
	return side == 1, price, totalVolume, orderCount, nil
}

func decodeOrderRecord(payload []byte) (engine.OrderSnapshot, error) {
	if len(payload) != orderRecordSize || payload[59] > 1 {
		return engine.OrderSnapshot{}, ErrCorruptSnapshot
	}
	return engine.OrderSnapshot{
		ID:                engine.OrderID(binary.LittleEndian.Uint64(payload[0:8])),
		UserID:            int64(binary.LittleEndian.Uint64(payload[8:16])),
		Price:             engine.PriceTicks(int64(binary.LittleEndian.Uint64(payload[16:24]))),
		Size:              engine.QtyLots(int64(binary.LittleEndian.Uint64(payload[24:32]))),
		OriginalSize:      engine.QtyLots(int64(binary.LittleEndian.Uint64(payload[32:40]))),
		FilledSize:        engine.QtyLots(int64(binary.LittleEndian.Uint64(payload[40:48]))),
		Timestamp:         int64(binary.LittleEndian.Uint64(payload[48:56])),
		Type:              engine.OrderType(payload[56]),
		QuantityUnit:      engine.QuantityUnit(payload[57]),
		TimeInForce:       engine.TimeInForce(payload[58]),
		Bid:               payload[59] == 1,
		Status:            engine.OrderStatus(payload[60]),
		TerminationReason: engine.TerminationReason(payload[61]),
	}, nil
}

func restoreV4Prefix(
	ctx context.Context,
	prefix snapshotPrefix,
	rest io.Reader,
	expectedMarket string,
	book *engine.Orderbook,
	options StreamOptions,
	scratch *[]byte,
) (uint32, error) {
	if expectedMarket != "" && prefix.header.Market != expectedMarket {
		return 0, fmt.Errorf(
			"snapshot: market mismatch file=%q requested=%q",
			prefix.header.Market,
			expectedMarket,
		)
	}
	rules := engine.MarketRules{
		PriceScale:   prefix.header.PriceScale,
		QtyScale:     prefix.header.QtyScale,
		QuoteScale:   prefix.header.QuoteScale,
		PriceTick:    1,
		BaseLotSize:  1,
		QuoteStep:    1,
		ScaleVersion: prefix.header.ScaleVersion,
	}
	if err := book.SetMarketRules(rules); err != nil {
		return 0, err
	}

	headerRaw := prefix.raw[:snapshotHeaderSizeV4]
	seed := make([]byte, 0, 44+len(prefix.header.Market))
	seed = append(seed, headerRaw[:44]...)
	seed = append(seed, prefix.header.Market...)
	chunks := newV4ChunkReader(rest, maxStreamChunkSize, seed, scratch)

	builder, err := book.BeginRestore(int(prefix.header.OrderCountHint), !options.Validated)
	if err != nil {
		return 0, err
	}
	defer builder.Abort()

	var askLevels uint64
	var bidLevels uint64
	var orders uint64
	var levelRaw [levelHeaderSize]byte
	for {
		eof, err := readFullAllowEOF(chunks, levelRaw[:])
		if err != nil {
			return 0, fmt.Errorf("%w: V4 level: %v", ErrInvalidStream, err)
		}
		if eof {
			break
		}
		bid, price, totalVolume, orderCount, err := parseLevelRecord(levelRaw[:])
		if err != nil {
			return 0, err
		}
		if bid {
			bidLevels++
		} else {
			askLevels++
		}
		if err := builder.BeginLevel(bid, price, totalVolume, orderCount); err != nil {
			return 0, err
		}
		var orderRaw [orderRecordSize]byte
		for orderIndex := 0; orderIndex < orderCount; orderIndex++ {
			if err := ctx.Err(); err != nil {
				return 0, err
			}
			if _, err := io.ReadFull(chunks, orderRaw[:]); err != nil {
				return 0, fmt.Errorf("%w: V4 order %d: %v", ErrInvalidStream, orderIndex, err)
			}
			order, err := decodeOrderRecord(orderRaw[:])
			if err != nil {
				return 0, err
			}
			if err := builder.AddOrder(order); err != nil {
				return 0, err
			}
			if options.OnOrder != nil {
				if err := options.OnOrder(order); err != nil {
					return 0, err
				}
			}
			orders++
		}
		if err := builder.EndLevel(); err != nil {
			return 0, err
		}
	}

	var trailer [streamTrailerSize]byte
	if _, err := io.ReadFull(rest, trailer[:]); err != nil {
		return 0, fmt.Errorf("%w: V4 trailer: %v", ErrInvalidStream, err)
	}
	if binary.LittleEndian.Uint32(trailer[0:4]) != streamTrailerMagic {
		return 0, fmt.Errorf("%w: V4 trailer magic mismatch", ErrInvalidStream)
	}
	if binary.LittleEndian.Uint64(trailer[4:12]) != askLevels ||
		binary.LittleEndian.Uint64(trailer[12:20]) != bidLevels ||
		binary.LittleEndian.Uint64(trailer[20:28]) != orders ||
		binary.LittleEndian.Uint64(trailer[28:36]) != uint64(chunks.payload) {
		return 0, fmt.Errorf("%w: V4 trailer counts mismatch", ErrInvalidStream)
	}
	streamCRC := crc32.Update(chunks.streamCRC, crc32.IEEETable, trailer[:36])
	if streamCRC != binary.LittleEndian.Uint32(trailer[36:40]) {
		return 0, fmt.Errorf("%w: V4 stream checksum mismatch", ErrInvalidStream)
	}
	if err := builder.Commit(); err != nil {
		return 0, err
	}
	return streamCRC, nil
}

// RestoreStream decodes one V4 snapshot stream directly into book.
func RestoreStream(
	ctx context.Context,
	src io.Reader,
	expectedMarket string,
	book *engine.Orderbook,
	options StreamOptions,
) (Header, uint32, int64, error) {
	normalized, err := options.normalized()
	if err != nil {
		return Header{}, 0, 0, err
	}
	counting := &countingReader{src: src}
	prefix, err := inspectSnapshotPrefix(counting)
	if err != nil {
		return Header{}, 0, counting.n, err
	}
	var scratch []byte
	streamCRC, err := restoreV4Prefix(
		ctx,
		prefix,
		counting,
		expectedMarket,
		book,
		normalized,
		&scratch,
	)
	return prefix.header, streamCRC, counting.n, err
}

// ReadBundleStream restores every Bundle V2 entry into a caller-resolved
// orderbook and returns only lightweight headers.
func ReadBundleStream(
	ctx context.Context,
	path string,
	expectedEntries int,
	resolveBook func(Header) (*engine.Orderbook, error),
	options StreamOptions,
) ([]Header, int64, error) {
	if resolveBook == nil {
		return nil, 0, fmt.Errorf("snapshot: resolveBook must not be nil")
	}
	normalized, err := options.normalized()
	if err != nil {
		return nil, 0, err
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, 0, fmt.Errorf("snapshot: open bundle: %w", err)
	}
	defer file.Close()

	var header [bundleHeaderSizeV2]byte
	if _, err := io.ReadFull(file, header[:]); err != nil {
		return nil, 0, fmt.Errorf("%w: bundle header: %v", ErrInvalidBundle, err)
	}
	if binary.LittleEndian.Uint32(header[0:4]) != bundleMagic {
		return nil, 0, fmt.Errorf("%w: bundle magic mismatch", ErrInvalidBundle)
	}
	if binary.LittleEndian.Uint16(header[4:6]) != bundleVersionV2 {
		return nil, 0, fmt.Errorf("%w: unsupported bundle version", ErrInvalidBundle)
	}
	if binary.LittleEndian.Uint16(header[6:8]) != bundleHeaderSizeV2 ||
		binary.LittleEndian.Uint32(header[16:20]) != crc32.ChecksumIEEE(header[:16]) {
		return nil, 0, fmt.Errorf("%w: invalid bundle V2 header", ErrInvalidBundle)
	}
	if binary.LittleEndian.Uint32(header[12:16]) != 0 {
		return nil, 0, fmt.Errorf("%w: unsupported bundle V2 flags", ErrInvalidBundle)
	}
	count := int(binary.LittleEndian.Uint32(header[8:12]))
	if count > maxBundleEntries || (expectedEntries > 0 && count != expectedEntries) {
		return nil, 0, fmt.Errorf("%w: unexpected bundle count %d", ErrInvalidBundle, count)
	}

	bundleCRC := crc32.ChecksumIEEE(header[:])
	headers := make([]Header, 0, count)
	entriesBytes := int64(0)
	var readScratch []byte
	for i := 0; i < count; i++ {
		entryStart, err := file.Seek(0, io.SeekCurrent)
		if err != nil {
			return nil, int64(bundleHeaderSizeV2), err
		}
		prefixReader := &countingReader{src: file}
		prefix, err := inspectSnapshotPrefix(prefixReader)
		if err != nil {
			return nil, int64(bundleHeaderSizeV2), fmt.Errorf("snapshot: entry %d: %w", i, err)
		}
		book, err := resolveBook(prefix.header)
		if err != nil {
			return nil, int64(bundleHeaderSizeV2), err
		}
		streamCRC, err := restoreV4Prefix(
			ctx,
			prefix,
			file,
			prefix.header.Market,
			book,
			normalized,
			&readScratch,
		)
		if err != nil {
			return nil, int64(bundleHeaderSizeV2), err
		}
		entryEnd, err := file.Seek(0, io.SeekCurrent)
		if err != nil {
			return nil, int64(bundleHeaderSizeV2), err
		}
		entriesBytes += entryEnd - entryStart
		headers = append(headers, prefix.header)
		var crcBytes [4]byte
		binary.LittleEndian.PutUint32(crcBytes[:], streamCRC)
		bundleCRC = crc32.Update(bundleCRC, crc32.IEEETable, crcBytes[:])
	}

	var trailer [bundleTrailerSize]byte
	if _, err := io.ReadFull(file, trailer[:]); err != nil {
		return nil, int64(bundleHeaderSizeV2), fmt.Errorf("%w: bundle trailer: %v", ErrInvalidBundle, err)
	}
	if binary.LittleEndian.Uint32(trailer[0:4]) != bundleTrailerMagic ||
		int(binary.LittleEndian.Uint32(trailer[4:8])) != count {
		return nil, int64(bundleHeaderSizeV2), fmt.Errorf("%w: invalid bundle trailer", ErrInvalidBundle)
	}
	trailerEntriesBytes := int64(binary.LittleEndian.Uint64(trailer[8:16]))
	if trailerEntriesBytes != entriesBytes {
		return nil, int64(bundleHeaderSizeV2), fmt.Errorf(
			"%w: bundle entries bytes=%d expected=%d",
			ErrInvalidBundle,
			entriesBytes,
			trailerEntriesBytes,
		)
	}
	bundleCRC = crc32.Update(bundleCRC, crc32.IEEETable, trailer[:20])
	if bundleCRC != binary.LittleEndian.Uint32(trailer[20:24]) {
		return nil, int64(bundleHeaderSizeV2), fmt.Errorf("%w: bundle checksum mismatch", ErrInvalidBundle)
	}
	return headers, int64(bundleHeaderSizeV2) + entriesBytes + bundleTrailerSize, nil
}

// LoadBundleHeader reads and validates only the Bundle V2 header.
func LoadBundleHeader(path string) (version uint16, entries int, err error) {
	file, err := os.Open(path)
	if err != nil {
		return 0, 0, err
	}
	defer file.Close()
	var header [bundleHeaderSizeV2]byte
	if _, err := io.ReadFull(file, header[:]); err != nil {
		return 0, 0, err
	}
	if binary.LittleEndian.Uint32(header[0:4]) != bundleMagic ||
		binary.LittleEndian.Uint16(header[4:6]) != bundleVersionV2 ||
		binary.LittleEndian.Uint16(header[6:8]) != bundleHeaderSizeV2 ||
		binary.LittleEndian.Uint32(header[16:20]) != crc32.ChecksumIEEE(header[:16]) {
		return 0, 0, ErrInvalidBundle
	}
	return bundleVersionV2, int(binary.LittleEndian.Uint32(header[8:12])), nil
}

// LoadSnapshotHeader reads and validates only a Snapshot V4 header.
func LoadSnapshotHeader(path string) (Header, error) {
	file, err := os.Open(path)
	if err != nil {
		return Header{}, err
	}
	defer file.Close()
	prefix, err := inspectSnapshotPrefix(file)
	if err != nil {
		return Header{}, err
	}
	return prefix.header, nil
}

// RestoreFileStream restores one V4 snapshot file directly into book.
func RestoreFileStream(
	ctx context.Context,
	path string,
	expectedMarket string,
	book *engine.Orderbook,
	options StreamOptions,
) (Header, int64, error) {
	file, err := os.Open(path)
	if err != nil {
		return Header{}, 0, err
	}
	defer file.Close()
	header, _, read, err := RestoreStream(ctx, file, expectedMarket, book, options)
	return header, read, err
}

// WriteBundleFileStream is kept as a file-specific alias.
func WriteBundleFileStream(
	ctx context.Context,
	path string,
	sources []BookSource,
	options StreamOptions,
) (int64, error) {
	return WriteBundleStream(ctx, path, sources, options)
}
