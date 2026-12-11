package ingest

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"
)

const (
	requestMagic              uint32 = 0x4e495843
	requestVersionV1          uint16 = 1
	requestVersionV2          uint16 = 2
	requestVersionV3          uint16 = 3
	requestHeaderSize         uint16 = 16
	maxPayloadSize                   = 16 << 20
	maxBatchItems                    = 65_535
	maxRetainedRequestPayload        = 4 << 20
	batchResponseVersion             = byte(2)
	requestVersion                   = requestVersionV1
)

var (
	ErrInvalidFrame = errors.New("ingest: invalid frame")
	ErrRemote       = errors.New("ingest: remote append failed")
)

type Appender interface {
	Append(ctx context.Context, payload []byte) (uint64, error)
}

// AppendResult is the terminal result for one command in an ordered batch.
type AppendResult struct {
	Index uint64
	Err   error
}

// BatchAppender accepts command payloads in slice order and must preserve that
// order through admission, durability, and matching.
type BatchAppender interface {
	AppendBatch(ctx context.Context, payloads [][]byte) ([]AppendResult, error)
}

// BatchAppenderInto is the allocation-conscious batch interface. The returned
// slice may alias resultsBuf and must remain valid until the server writes its
// response.
type BatchAppenderInto interface {
	AppendBatchInto(
		ctx context.Context,
		payloads [][]byte,
		resultsBuf []AppendResult,
	) ([]AppendResult, error)
}

type Server struct {
	path     string
	appender Appender
	listener net.Listener
	ctx      context.Context
	cancel   context.CancelFunc

	mu    sync.Mutex
	conns map[net.Conn]struct{}
	wg    sync.WaitGroup
}

func NewServer(path string, appender Appender) (*Server, error) {
	if path == "" {
		return nil, fmt.Errorf("ingest: socket path must not be empty")
	}
	if appender == nil {
		return nil, fmt.Errorf("ingest: appender must not be nil")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, fmt.Errorf("ingest: create socket directory: %w", err)
	}
	if err := removeStaleSocket(path); err != nil {
		return nil, err
	}

	listener, err := net.Listen("unix", path)
	if err != nil {
		return nil, fmt.Errorf("ingest: listen unix socket: %w", err)
	}
	if err := os.Chmod(path, 0o600); err != nil {
		_ = listener.Close()
		return nil, fmt.Errorf("ingest: chmod socket: %w", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Server{
		path:     path,
		appender: appender,
		listener: listener,
		ctx:      ctx,
		cancel:   cancel,
		conns:    make(map[net.Conn]struct{}),
	}, nil
}

func (s *Server) Serve() error {
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return nil
			}
			return fmt.Errorf("ingest: accept: %w", err)
		}
		s.mu.Lock()
		s.conns[conn] = struct{}{}
		s.mu.Unlock()
		s.wg.Add(1)
		go s.handle(conn)
	}
}

func (s *Server) Close() error {
	s.cancel()
	err := s.listener.Close()
	s.mu.Lock()
	for conn := range s.conns {
		_ = conn.Close()
	}
	s.mu.Unlock()
	s.wg.Wait()
	removeErr := os.Remove(s.path)
	if errors.Is(removeErr, os.ErrNotExist) {
		removeErr = nil
	}
	if err != nil && !errors.Is(err, net.ErrClosed) {
		return err
	}
	if removeErr != nil {
		return fmt.Errorf("ingest: remove socket: %w", removeErr)
	}
	return nil
}

func (s *Server) handle(conn net.Conn) {
	defer s.wg.Done()
	defer func() {
		s.mu.Lock()
		delete(s.conns, conn)
		s.mu.Unlock()
		_ = conn.Close()
	}()

	var readBuffer []byte
	var payloadBuffer [][]byte
	var resultsBuffer []AppendResult
	var responseBuffer []byte
	for {
		version, payloads, timeout, nextBuffer, nextPayloads, err := readRequestInto(
			conn,
			readBuffer,
			payloadBuffer,
		)
		readBuffer = nextBuffer
		payloadBuffer = nextPayloads
		if errors.Is(err, io.EOF) {
			return
		}
		if err != nil {
			if version == requestVersionV2 || version == requestVersionV3 {
				_ = writeBatchResponse(conn, nil, err)
			} else {
				_ = writeResponse(conn, 0, ErrInvalidFrame)
			}
			return
		}
		if version == requestVersionV2 || version == requestVersionV3 {
			requestCtx := s.ctx
			cancel := func() {}
			if timeout > 0 {
				requestCtx, cancel = context.WithTimeout(s.ctx, timeout)
			}
			results, appendErr := s.appendBatch(requestCtx, payloads, resultsBuffer)
			resultsBuffer = results
			cancel()
			responseBuffer = appendBatchResponse(responseBuffer[:0], results, appendErr)
			if err := writeFull(conn, responseBuffer); err != nil {
				return
			}
			if cap(readBuffer) > maxRetainedRequestPayload {
				readBuffer = nil
			}
			continue
		}
		index, appendErr := s.appender.Append(s.ctx, payloads[0])
		if err := writeResponse(conn, index, appendErr); err != nil {
			return
		}
		if cap(readBuffer) > maxRetainedRequestPayload {
			readBuffer = nil
		}
	}
}

func (s *Server) appendBatch(
	ctx context.Context,
	payloads [][]byte,
	resultsBuf []AppendResult,
) ([]AppendResult, error) {
	if batchAppender, ok := s.appender.(BatchAppenderInto); ok {
		return batchAppender.AppendBatchInto(ctx, payloads, resultsBuf)
	}
	if batchAppender, ok := s.appender.(BatchAppender); ok {
		return batchAppender.AppendBatch(ctx, payloads)
	}
	results := make([]AppendResult, len(payloads))
	for i := range payloads {
		index, err := s.appender.Append(ctx, payloads[i])
		results[i] = AppendResult{Index: index, Err: err}
	}
	return results, nil
}

type Client struct {
	Path string

	mu       sync.Mutex
	conn     net.Conn
	writeBuf []byte
}

func (c *Client) Append(ctx context.Context, payload []byte) (uint64, error) {
	if c.Path == "" {
		return 0, fmt.Errorf("ingest: socket path must not be empty")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if len(payload) > maxPayloadSize {
		return 0, fmt.Errorf("%w: payload too large", ErrInvalidFrame)
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn == nil {
		dialer := net.Dialer{}
		conn, err := dialer.DialContext(ctx, "unix", c.Path)
		if err != nil {
			return 0, fmt.Errorf("ingest: dial: %w", err)
		}
		c.conn = conn
	}
	if deadline, ok := ctx.Deadline(); ok {
		if err := c.conn.SetDeadline(deadline); err != nil {
			c.closeLocked()
			return 0, fmt.Errorf("ingest: set deadline: %w", err)
		}
	} else {
		if err := c.conn.SetDeadline(time.Time{}); err != nil {
			c.closeLocked()
			return 0, fmt.Errorf("ingest: clear deadline: %w", err)
		}
	}
	if err := writeRequest(c.conn, payload); err != nil {
		c.closeLocked()
		return 0, err
	}
	status, index, message, err := readResponse(c.conn)
	if err != nil {
		c.closeLocked()
		return 0, err
	}
	if status != 0 {
		return 0, fmt.Errorf("%w: %s", ErrRemote, message)
	}
	return index, nil
}

// AppendBatch writes all payloads as one ordered batch and waits for one
// terminal result per command.
func (c *Client) AppendBatch(
	ctx context.Context,
	payloads [][]byte,
) ([]AppendResult, error) {
	return c.AppendBatchInto(ctx, payloads, nil)
}

// AppendBatchInto is the allocation-conscious form of AppendBatch. The caller
// may pass a reusable results buffer; the returned slice aliases that buffer
// until the next call on this client.
func (c *Client) AppendBatchInto(
	ctx context.Context,
	payloads [][]byte,
	resultsBuf []AppendResult,
) ([]AppendResult, error) {
	if c.Path == "" {
		return nil, fmt.Errorf("ingest: socket path must not be empty")
	}
	if len(payloads) == 0 {
		return []AppendResult{}, nil
	}
	if len(payloads) > maxBatchItems {
		return nil, fmt.Errorf("%w: too many batch items", ErrInvalidFrame)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn == nil {
		dialer := net.Dialer{}
		conn, err := dialer.DialContext(ctx, "unix", c.Path)
		if err != nil {
			return nil, fmt.Errorf("ingest: dial: %w", err)
		}
		c.conn = conn
	}
	if deadline, ok := ctx.Deadline(); ok {
		if err := c.conn.SetDeadline(deadline); err != nil {
			c.closeLocked()
			return nil, fmt.Errorf("ingest: set deadline: %w", err)
		}
	} else if err := c.conn.SetDeadline(time.Time{}); err != nil {
		c.closeLocked()
		return nil, fmt.Errorf("ingest: clear deadline: %w", err)
	}
	var err error
	c.writeBuf, err = appendBatchRequestV3(
		c.writeBuf[:0],
		payloads,
		contextRemainingTimeout(ctx),
	)
	if err != nil {
		return nil, err
	}
	if err := writeFull(c.conn, c.writeBuf); err != nil {
		c.closeLocked()
		return nil, err
	}
	results, err := readBatchResponseInto(c.conn, resultsBuf)
	if err != nil {
		c.closeLocked()
		return nil, err
	}
	if len(results) != len(payloads) {
		c.closeLocked()
		return nil, fmt.Errorf(
			"%w: response count %d does not match request count %d",
			ErrInvalidFrame,
			len(results),
			len(payloads),
		)
	}
	return results, nil
}

func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn == nil {
		return nil
	}
	err := c.conn.Close()
	c.conn = nil
	if err != nil {
		return fmt.Errorf("ingest: close client: %w", err)
	}
	return nil
}

func (c *Client) closeLocked() {
	if c.conn != nil {
		_ = c.conn.Close()
		c.conn = nil
	}
}

func writeRequest(w io.Writer, payload []byte) error {
	return writeRequestVersion(w, requestVersionV1, payload)
}

func writeBatchRequest(w io.Writer, payloads [][]byte) error {
	return writeBatchRequestContext(w, payloads, 0)
}

func writeBatchRequestContext(
	w io.Writer,
	payloads [][]byte,
	timeout time.Duration,
) error {
	frame, err := appendBatchRequestV3(nil, payloads, timeout)
	if err != nil {
		return err
	}
	return writeFull(w, frame)
}

func appendBatchRequestV3(
	dst []byte,
	payloads [][]byte,
	timeout time.Duration,
) ([]byte, error) {
	if len(payloads) == 0 || len(payloads) > maxBatchItems {
		return dst, fmt.Errorf("%w: invalid batch item count", ErrInvalidFrame)
	}
	payloadSize := 8
	for i := range payloads {
		if len(payloads[i]) > maxPayloadSize {
			return dst, fmt.Errorf("%w: batch item too large", ErrInvalidFrame)
		}
		payloadSize += 4 + len(payloads[i])
	}
	if payloadSize > maxPayloadSize {
		return dst, fmt.Errorf("%w: batch payload too large", ErrInvalidFrame)
	}
	timeoutMillis := uint32(0)
	if timeout > 0 {
		timeoutMillis = uint32((timeout + time.Millisecond - 1) / time.Millisecond)
	}

	start := len(dst)
	dst = slices.Grow(dst, int(requestHeaderSize)+payloadSize)
	dst = dst[:start+int(requestHeaderSize)+payloadSize]
	frame := dst[start:]
	header := frame[:requestHeaderSize]
	payload := frame[requestHeaderSize:]
	binary.LittleEndian.PutUint32(payload[:4], uint32(len(payloads)))
	binary.LittleEndian.PutUint32(payload[4:8], timeoutMillis)
	offset := 8
	for i := range payloads {
		binary.LittleEndian.PutUint32(payload[offset:offset+4], uint32(len(payloads[i])))
		offset += 4
		copy(payload[offset:], payloads[i])
		offset += len(payloads[i])
	}
	binary.LittleEndian.PutUint32(header[0:4], requestMagic)
	binary.LittleEndian.PutUint16(header[4:6], requestVersionV3)
	binary.LittleEndian.PutUint16(header[6:8], requestHeaderSize)
	binary.LittleEndian.PutUint32(header[8:12], uint32(payloadSize))
	binary.LittleEndian.PutUint32(header[12:16], crc32.ChecksumIEEE(payload))
	return dst, nil
}

func writeRequestVersion(w io.Writer, version uint16, payload []byte) error {
	if len(payload) > maxPayloadSize {
		return fmt.Errorf("%w: payload too large", ErrInvalidFrame)
	}
	frame := make([]byte, int(requestHeaderSize)+len(payload))
	binary.LittleEndian.PutUint32(frame[0:4], requestMagic)
	binary.LittleEndian.PutUint16(frame[4:6], version)
	binary.LittleEndian.PutUint16(frame[6:8], requestHeaderSize)
	binary.LittleEndian.PutUint32(frame[8:12], uint32(len(payload)))
	binary.LittleEndian.PutUint32(frame[12:16], crc32.ChecksumIEEE(payload))
	copy(frame[requestHeaderSize:], payload)
	return writeFull(w, frame)
}

func readRequest(r io.Reader) (uint16, [][]byte, time.Duration, error) {
	version, payloads, timeout, _, _, err := readRequestInto(r, nil, nil)
	return version, payloads, timeout, err
}

func readRequestInto(
	r io.Reader,
	buffer []byte,
	payloadBuffer [][]byte,
) (uint16, [][]byte, time.Duration, []byte, [][]byte, error) {
	var header [requestHeaderSize]byte
	n, err := io.ReadFull(r, header[:])
	if err == io.EOF && n == 0 {
		return 0, nil, 0, buffer, payloadBuffer, io.EOF
	}
	if err != nil {
		return 0, nil, 0, buffer, payloadBuffer, fmt.Errorf("%w: header", ErrInvalidFrame)
	}
	version := binary.LittleEndian.Uint16(header[4:6])
	if binary.LittleEndian.Uint32(header[0:4]) != requestMagic ||
		(version != requestVersionV1 && version != requestVersionV2 && version != requestVersionV3) ||
		binary.LittleEndian.Uint16(header[6:8]) != requestHeaderSize {
		return version, nil, 0, buffer, payloadBuffer, ErrInvalidFrame
	}
	payloadSize := binary.LittleEndian.Uint32(header[8:12])
	if payloadSize > maxPayloadSize {
		return version, nil, 0, buffer, payloadBuffer, fmt.Errorf("%w: payload too large", ErrInvalidFrame)
	}
	if cap(buffer) < int(payloadSize) {
		buffer = make([]byte, payloadSize)
	} else {
		buffer = buffer[:payloadSize]
	}
	payload := buffer
	if _, err := io.ReadFull(r, payload); err != nil {
		return version, nil, 0, buffer, payloadBuffer, fmt.Errorf("%w: payload", ErrInvalidFrame)
	}
	if crc32.ChecksumIEEE(payload) != binary.LittleEndian.Uint32(header[12:16]) {
		return version, nil, 0, buffer, payloadBuffer, fmt.Errorf("%w: checksum mismatch", ErrInvalidFrame)
	}
	if version == requestVersionV1 {
		payloadBuffer = payloadBuffer[:0]
		if cap(payloadBuffer) < 1 {
			payloadBuffer = make([][]byte, 1)
		} else {
			payloadBuffer = payloadBuffer[:1]
		}
		payloadBuffer[0] = payload
		return version, payloadBuffer, 0, buffer, payloadBuffer, nil
	}
	if version == requestVersionV3 {
		payloads, timeout, err := decodeBatchPayloadV3Into(payload, payloadBuffer)
		return version, payloads, timeout, buffer, payloads, err
	}
	payloads, err := decodeBatchPayloadAtOffsetInto(payload, 0, payloadBuffer)
	if err != nil {
		return version, nil, 0, buffer, payloads, err
	}
	return version, payloads, 0, buffer, payloads, nil
}

func encodeBatchPayload(payloads [][]byte) ([]byte, error) {
	return encodeBatchPayloadAtOffset(payloads, 0, false)
}

func encodeBatchPayloadV3(payloads [][]byte, timeout time.Duration) ([]byte, error) {
	timeoutMillis := uint32(0)
	if timeout > 0 {
		timeoutMillis = uint32((timeout + time.Millisecond - 1) / time.Millisecond)
	}
	return encodeBatchPayloadAtOffset(payloads, timeoutMillis, true)
}

func encodeBatchPayloadAtOffset(
	payloads [][]byte,
	timeoutMillis uint32,
	includeTimeout bool,
) ([]byte, error) {
	if len(payloads) == 0 || len(payloads) > maxBatchItems {
		return nil, fmt.Errorf("%w: invalid batch item count", ErrInvalidFrame)
	}
	size := 4
	if includeTimeout {
		size += 4
	}
	for i := range payloads {
		if len(payloads[i]) > maxPayloadSize {
			return nil, fmt.Errorf("%w: batch item too large", ErrInvalidFrame)
		}
		size += 4 + len(payloads[i])
	}
	if size > maxPayloadSize {
		return nil, fmt.Errorf("%w: batch payload too large", ErrInvalidFrame)
	}
	payload := make([]byte, size)
	binary.LittleEndian.PutUint32(payload[:4], uint32(len(payloads)))
	offset := 4
	if includeTimeout {
		binary.LittleEndian.PutUint32(payload[offset:offset+4], timeoutMillis)
		offset += 4
	}
	for i := range payloads {
		binary.LittleEndian.PutUint32(payload[offset:offset+4], uint32(len(payloads[i])))
		offset += 4
		copy(payload[offset:], payloads[i])
		offset += len(payloads[i])
	}
	return payload, nil
}

func contextRemainingTimeout(ctx context.Context) time.Duration {
	deadline, ok := ctx.Deadline()
	if !ok {
		return 0
	}
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return time.Millisecond
	}
	return remaining
}

func decodeBatchPayload(payload []byte) ([][]byte, error) {
	return decodeBatchPayloadAtOffset(payload, 0)
}

func decodeBatchPayloadV3(payload []byte) ([][]byte, time.Duration, error) {
	return decodeBatchPayloadV3Into(payload, nil)
}

func decodeBatchPayloadV3Into(payload []byte, dst [][]byte) ([][]byte, time.Duration, error) {
	if len(payload) < 8 {
		return nil, 0, fmt.Errorf("%w: truncated v3 batch header", ErrInvalidFrame)
	}
	timeoutMillis := binary.LittleEndian.Uint32(payload[4:8])
	payloads, err := decodeBatchPayloadAtOffsetInto(payload, 4, dst)
	if err != nil {
		return nil, 0, err
	}
	return payloads, time.Duration(timeoutMillis) * time.Millisecond, nil
}

func decodeBatchPayloadAtOffset(payload []byte, extraOffset int) ([][]byte, error) {
	return decodeBatchPayloadAtOffsetInto(payload, extraOffset, nil)
}

func decodeBatchPayloadAtOffsetInto(payload []byte, extraOffset int, dst [][]byte) ([][]byte, error) {
	if len(payload) < 4 {
		return nil, fmt.Errorf("%w: truncated batch header", ErrInvalidFrame)
	}
	count := int(binary.LittleEndian.Uint32(payload[:4]))
	if count <= 0 || count > maxBatchItems {
		return nil, fmt.Errorf("%w: invalid batch item count", ErrInvalidFrame)
	}
	payloads := dst
	if cap(payloads) < count {
		payloads = make([][]byte, count)
	} else {
		payloads = payloads[:count]
	}
	offset := 4 + extraOffset
	for i := 0; i < count; i++ {
		if len(payload)-offset < 4 {
			return nil, fmt.Errorf("%w: truncated batch item length", ErrInvalidFrame)
		}
		size := int(binary.LittleEndian.Uint32(payload[offset : offset+4]))
		offset += 4
		if size < 0 || len(payload)-offset < size {
			return nil, fmt.Errorf("%w: truncated batch item", ErrInvalidFrame)
		}
		payloads[i] = payload[offset : offset+size]
		offset += size
	}
	if offset != len(payload) {
		return nil, fmt.Errorf("%w: trailing batch payload", ErrInvalidFrame)
	}
	return payloads, nil
}

func writeResponse(w io.Writer, index uint64, appendErr error) error {
	message := ""
	if appendErr != nil {
		message = appendErr.Error()
	}
	frame := make([]byte, 11+len(message))
	if appendErr != nil {
		frame[0] = 1
	}
	binary.LittleEndian.PutUint64(frame[1:9], index)
	binary.LittleEndian.PutUint16(frame[9:11], uint16(len(message)))
	copy(frame[11:], message)
	return writeFull(w, frame)
}

func readResponse(r io.Reader) (byte, uint64, string, error) {
	var header [11]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return 0, 0, "", fmt.Errorf("ingest: read response: %w", err)
	}
	if header[0] > 1 {
		return 0, 0, "", fmt.Errorf("ingest: invalid response status")
	}
	messageLen := int(binary.LittleEndian.Uint16(header[9:11]))
	message := make([]byte, messageLen)
	if _, err := io.ReadFull(r, message); err != nil {
		return 0, 0, "", fmt.Errorf("ingest: read response message: %w", err)
	}
	return header[0], binary.LittleEndian.Uint64(header[1:9]), string(message), nil
}

func writeBatchResponse(w io.Writer, results []AppendResult, appendErr error) error {
	frame := appendBatchResponse(nil, results, appendErr)
	return writeFull(w, frame)
}

func appendBatchResponse(dst []byte, results []AppendResult, appendErr error) []byte {
	message := ""
	if appendErr != nil {
		message = appendErr.Error()
	}
	size := 1 + 4 + 4 + len(message)
	for i := range results {
		itemMessage := ""
		if results[i].Err != nil {
			itemMessage = results[i].Err.Error()
		}
		size += 1 + 8 + 4 + len(itemMessage)
	}
	frame := slices.Grow(dst, size)
	frame = frame[:size]
	frame[0] = batchResponseVersion
	binary.LittleEndian.PutUint32(frame[1:5], uint32(len(message)))
	binary.LittleEndian.PutUint32(frame[5:9], uint32(len(results)))
	offset := 9
	copy(frame[offset:], message)
	offset += len(message)
	for i := range results {
		status := byte(0)
		if results[i].Err != nil {
			status = 1
		}
		frame[offset] = status
		binary.LittleEndian.PutUint64(frame[offset+1:offset+9], results[i].Index)
		itemMessage := ""
		if results[i].Err != nil {
			itemMessage = results[i].Err.Error()
		}
		binary.LittleEndian.PutUint32(frame[offset+9:offset+13], uint32(len(itemMessage)))
		offset += 13
		copy(frame[offset:], itemMessage)
		offset += len(itemMessage)
	}
	return frame
}

func readBatchResponse(r io.Reader) ([]AppendResult, error) {
	return readBatchResponseInto(r, nil)
}

func readBatchResponseInto(r io.Reader, dst []AppendResult) ([]AppendResult, error) {
	var header [9]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return nil, fmt.Errorf("ingest: read batch response header: %w", err)
	}
	if header[0] != batchResponseVersion {
		return nil, fmt.Errorf("%w: unsupported batch response version %d", ErrInvalidFrame, header[0])
	}
	messageSize := int(binary.LittleEndian.Uint32(header[1:5]))
	count := int(binary.LittleEndian.Uint32(header[5:9]))
	if count > maxBatchItems || messageSize > maxPayloadSize {
		return nil, fmt.Errorf("%w: invalid batch response size", ErrInvalidFrame)
	}
	if messageSize > 0 {
		message := make([]byte, messageSize)
		if _, err := io.ReadFull(r, message); err != nil {
			return nil, fmt.Errorf("ingest: read batch response message: %w", err)
		}
		return nil, fmt.Errorf("%w: %s", ErrRemote, string(message))
	}
	results := dst
	if cap(results) < count {
		results = make([]AppendResult, count)
	} else {
		results = results[:count]
	}
	var itemHeader [13]byte
	for i := 0; i < count; i++ {
		if _, err := io.ReadFull(r, itemHeader[:]); err != nil {
			return nil, fmt.Errorf("ingest: read batch item header: %w", err)
		}
		status := itemHeader[0]
		if status > 1 {
			return nil, fmt.Errorf("%w: invalid batch item status", ErrInvalidFrame)
		}
		index := binary.LittleEndian.Uint64(itemHeader[1:9])
		itemSize := int(binary.LittleEndian.Uint32(itemHeader[9:13]))
		if itemSize < 0 || itemSize > maxPayloadSize {
			return nil, fmt.Errorf("%w: invalid batch item message size", ErrInvalidFrame)
		}
		results[i] = AppendResult{Index: index}
		if status == 1 {
			itemMessage := make([]byte, itemSize)
			if _, err := io.ReadFull(r, itemMessage); err != nil {
				return nil, fmt.Errorf("ingest: read batch item message: %w", err)
			}
			results[i].Err = fmt.Errorf("%w: %s", ErrRemote, string(itemMessage))
		} else if itemSize > 0 {
			itemMessage := make([]byte, itemSize)
			if _, err := io.ReadFull(r, itemMessage); err != nil {
				return nil, fmt.Errorf("ingest: read batch item message: %w", err)
			}
		}
	}
	return results, nil
}

func writeFull(w io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := w.Write(data)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}

func removeStaleSocket(path string) error {
	if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return fmt.Errorf("ingest: stat socket: %w", err)
	}

	conn, err := net.DialTimeout("unix", path, 100*time.Millisecond)
	if err == nil {
		_ = conn.Close()
		return fmt.Errorf("ingest: socket is already in use")
	}
	if err := os.Remove(path); err != nil {
		return fmt.Errorf("ingest: remove stale socket: %w", err)
	}
	return nil
}
