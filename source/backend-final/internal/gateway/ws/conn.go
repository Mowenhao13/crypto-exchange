package ws

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

var (
	ErrSlowConsumer = errors.New("gateway/ws: slow consumer")
	ErrClosed       = errors.New("gateway/ws: connection closed")
)

// Conn is the minimal underlying WebSocket contract. gorilla implements it;
// tests and future drivers can provide a deterministic implementation.
type Conn interface {
	ReadMessage() (messageType int, p []byte, err error)
	WriteMessage(messageType int, data []byte) error
	WriteControl(messageType int, data []byte, deadline time.Time) error
	SetReadLimit(limit int64)
	SetReadDeadline(t time.Time) error
	SetPongHandler(h func(string) error)
	SetWriteDeadline(t time.Time) error
	Close() error
	RemoteAddr() net.Addr
}

// Eviction is emitted once when a client is removed from the registry.
type Eviction struct {
	ClientID uint64
	Stream   string
	Reason   string
	At       time.Time
}

// Client owns a single connection and exactly one write loop.
type Client struct {
	id     uint64
	stream string
	conn   Conn
	config PolicyConfig

	send   chan []byte
	closed chan struct{}

	closeOnce     sync.Once
	done          sync.WaitGroup
	evicted       atomic.Bool
	highWaterSeen atomic.Bool

	onEvict     func(Eviction)
	onHighWater func(Eviction)
	onClosed    func(uint64)
}

func newClient(id uint64, stream string, conn Conn, config PolicyConfig, onEvict, onHighWater func(Eviction), onClosed func(uint64)) *Client {
	config = config.normalized()
	c := &Client{
		id:          id,
		stream:      stream,
		conn:        conn,
		config:      config,
		send:        make(chan []byte, config.QueueSize),
		closed:      make(chan struct{}),
		onEvict:     onEvict,
		onHighWater: onHighWater,
		onClosed:    onClosed,
	}
	return c
}

// Enqueue publishes an immutable, pre-serialized frame to the connection.
func (c *Client) Enqueue(frame []byte) bool {
	if c == nil || c.isClosed() {
		return false
	}
	switch c.config.Policy {
	case PolicyConflateLatest:
		select {
		case c.send <- frame:
			return true
		default:
			// Keep only the newest value.
			select {
			case <-c.send:
			default:
			}
			select {
			case c.send <- frame:
				return true
			default:
				c.evict("conflate_race")
				return false
			}
		}
	case PolicyHighWaterEvict:
		high := int(float64(cap(c.send)) * c.config.HighWatermark)
		if high > 0 && len(c.send) >= high && c.highWaterSeen.CompareAndSwap(false, true) && c.onHighWater != nil {
			c.onHighWater(Eviction{ClientID: c.id, Stream: c.stream, Reason: "high_watermark", At: time.Now()})
		}
		select {
		case c.send <- frame:
			return true
		default:
			c.evict("slow_consumer")
			return false
		}
	default:
		select {
		case c.send <- frame:
			return true
		default:
			c.evict("slow_consumer")
			return false
		}
	}
}

func (c *Client) isClosed() bool {
	select {
	case <-c.closed:
		return true
	default:
		return false
	}
}

func (c *Client) evict(reason string) {
	if !c.evicted.CompareAndSwap(false, true) {
		return
	}
	if c.onEvict != nil {
		c.onEvict(Eviction{ClientID: c.id, Stream: c.stream, Reason: reason, At: time.Now()})
	}
	c.closeWithCode(websocket.CloseGoingAway, "slow consumer")
}

func (c *Client) closeWithCode(code int, reason string) {
	c.closeOnce.Do(func() {
		close(c.closed)
		_ = c.conn.WriteControl(
			websocket.CloseMessage,
			websocket.FormatCloseMessage(code, reason),
			time.Now().Add(c.config.CloseWait),
		)
		_ = c.conn.Close()
		if c.onClosed != nil {
			c.onClosed(c.id)
		}
	})
}

// Close sends 1001 for rolling restarts.
func (c *Client) Close() {
	c.closeWithCode(websocket.CloseGoingAway, "server shutting down")
}

// Run owns both pumps. readLoop handles pong/close; writeLoop serializes all
// writes. It returns when the connection is closed.
func (c *Client) Run() {
	c.done.Add(2)
	go c.writeLoop()
	go c.readLoop()
	c.done.Wait()
}

func (c *Client) readLoop() {
	defer c.done.Done()
	c.conn.SetReadLimit(1 << 20)
	_ = c.conn.SetReadDeadline(time.Now().Add(c.config.PongWait))
	c.conn.SetPongHandler(func(string) error {
		return c.conn.SetReadDeadline(time.Now().Add(c.config.PongWait))
	})
	for {
		if _, _, err := c.conn.ReadMessage(); err != nil {
			c.closeWithCode(websocket.CloseNormalClosure, "")
			return
		}
	}
}

func (c *Client) writeLoop() {
	defer c.done.Done()
	ping := time.NewTicker(c.config.PingInterval)
	defer ping.Stop()
	for {
		select {
		case <-c.closed:
			return
		case frame := <-c.send:
			_ = c.conn.SetWriteDeadline(time.Now().Add(c.config.WriteWait))
			if err := c.conn.WriteMessage(websocket.TextMessage, frame); err != nil {
				c.evict("write_timeout")
				return
			}
		case <-ping.C:
			if err := c.conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(c.config.WriteWait)); err != nil {
				c.evict("ping_timeout")
				return
			}
		}
	}
}

// Done is closed when the client starts stopping.
func (c *Client) Done() <-chan struct{} { return c.closed }

// ID returns the stable connection id.
func (c *Client) ID() uint64 { return c.id }

// RegistryShutdown is a convenience context used by registries.
type RegistryShutdown struct {
	Timeout time.Duration
}

func (s RegistryShutdown) Context() (context.Context, context.CancelFunc) {
	if s.Timeout <= 0 {
		s.Timeout = 500 * time.Millisecond
	}
	return context.WithTimeout(context.Background(), s.Timeout)
}
