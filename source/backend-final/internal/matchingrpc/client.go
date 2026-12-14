package matchingrpc

import (
	"bufio"
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// Client is a persistent, thread-safe framed TCP/UDS client to a matching-core shard.
type Client struct {
	network string
	addr    string
	timeout time.Duration

	mu     sync.Mutex
	conn   net.Conn
	reader *bufio.Reader
	nextID atomic.Uint64
}

func NewClient(network, addr string, timeout time.Duration) *Client {
	if network == "" {
		network = "tcp"
	}
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	return &Client{
		network: network,
		addr:    addr,
		timeout: timeout,
	}
}

func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn != nil {
		err := c.conn.Close()
		c.conn = nil
		c.reader = nil
		return err
	}
	return nil
}

func (c *Client) Send(ctx context.Context, req Request) (Response, error) {
	if req.RequestID == 0 {
		req.RequestID = c.nextID.Add(1)
	}
	if req.SubmittedAt.IsZero() {
		req.SubmittedAt = time.Now().UTC()
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if err := c.ensureConn(ctx); err != nil {
		return Response{}, err
	}

	deadline := time.Now().Add(c.timeout)
	if dl, ok := ctx.Deadline(); ok && dl.Before(deadline) {
		deadline = dl
	}
	_ = c.conn.SetDeadline(deadline)

	if err := writeFrame(c.conn, req); err != nil {
		c.resetConnLocked()
		return Response{}, err
	}

	var resp Response
	if err := readFrame(c.reader, &resp); err != nil {
		c.resetConnLocked()
		return Response{}, err
	}
	return resp, nil
}

func (c *Client) ensureConn(ctx context.Context) error {
	if c.conn != nil {
		return nil
	}
	if c.addr == "" {
		return errors.New("matchingrpc: empty target address")
	}
	dialer := net.Dialer{Timeout: c.timeout}
	conn, err := dialer.DialContext(ctx, c.network, c.addr)
	if err != nil {
		return err
	}
	c.conn = conn
	c.reader = bufio.NewReaderSize(conn, 64<<10)
	return nil
}

func (c *Client) resetConnLocked() {
	if c.conn != nil {
		_ = c.conn.Close()
		c.conn = nil
		c.reader = nil
	}
}
