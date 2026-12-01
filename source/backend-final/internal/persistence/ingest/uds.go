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
	"sync"
	"time"
)

const (
	requestMagic      uint32 = 0x4e495843
	requestVersion    uint16 = 1
	requestHeaderSize uint16 = 16
	maxPayloadSize           = 16 << 20
)

var (
	ErrInvalidFrame = errors.New("ingest: invalid frame")
	ErrRemote       = errors.New("ingest: remote append failed")
)

type Appender interface {
	Append(ctx context.Context, payload []byte) (uint64, error)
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

	for {
		payload, err := readRequest(conn)
		if errors.Is(err, io.EOF) {
			return
		}
		if err != nil {
			_ = writeResponse(conn, 0, ErrInvalidFrame)
			return
		}
		index, appendErr := s.appender.Append(s.ctx, payload)
		if err := writeResponse(conn, index, appendErr); err != nil {
			return
		}
	}
}

type Client struct {
	Path string

	mu   sync.Mutex
	conn net.Conn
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
	if len(payload) > maxPayloadSize {
		return fmt.Errorf("%w: payload too large", ErrInvalidFrame)
	}
	frame := make([]byte, int(requestHeaderSize)+len(payload))
	binary.LittleEndian.PutUint32(frame[0:4], requestMagic)
	binary.LittleEndian.PutUint16(frame[4:6], requestVersion)
	binary.LittleEndian.PutUint16(frame[6:8], requestHeaderSize)
	binary.LittleEndian.PutUint32(frame[8:12], uint32(len(payload)))
	binary.LittleEndian.PutUint32(frame[12:16], crc32.ChecksumIEEE(payload))
	copy(frame[requestHeaderSize:], payload)
	return writeFull(w, frame)
}

func readRequest(r io.Reader) ([]byte, error) {
	var header [requestHeaderSize]byte
	n, err := io.ReadFull(r, header[:])
	if err == io.EOF && n == 0 {
		return nil, io.EOF
	}
	if err != nil {
		return nil, fmt.Errorf("%w: header", ErrInvalidFrame)
	}
	if binary.LittleEndian.Uint32(header[0:4]) != requestMagic ||
		binary.LittleEndian.Uint16(header[4:6]) != requestVersion ||
		binary.LittleEndian.Uint16(header[6:8]) != requestHeaderSize {
		return nil, ErrInvalidFrame
	}
	payloadSize := binary.LittleEndian.Uint32(header[8:12])
	if payloadSize > maxPayloadSize {
		return nil, fmt.Errorf("%w: payload too large", ErrInvalidFrame)
	}
	payload := make([]byte, payloadSize)
	if _, err := io.ReadFull(r, payload); err != nil {
		return nil, fmt.Errorf("%w: payload", ErrInvalidFrame)
	}
	if crc32.ChecksumIEEE(payload) != binary.LittleEndian.Uint32(header[12:16]) {
		return nil, fmt.Errorf("%w: checksum mismatch", ErrInvalidFrame)
	}
	return payload, nil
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
