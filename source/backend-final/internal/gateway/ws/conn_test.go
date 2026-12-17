package ws

import (
	"context"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/cloudwego/hertz/pkg/app/server"
	"github.com/cloudwego/hertz/pkg/common/adaptor"
	"github.com/cloudwego/hertz/pkg/network/standard"
	"github.com/gorilla/websocket"
)

func TestRegistryHardEvictsSlowConsumer(t *testing.T) {
	registry := NewRegistry()
	serverConn, clientConn := newFakeConn()
	defer clientConn.Close()
	cfg := PolicyConfig{Policy: PolicyHardEvict, QueueSize: 1, WriteWait: 50 * time.Millisecond, PingInterval: time.Hour, PongWait: time.Hour}
	client := registry.NewClient("marketdata", serverConn, cfg)
	// Do not start Run: the write loop intentionally makes no progress, so the
	// second frame observes a full queue and evicts deterministically.
	if !client.Enqueue([]byte(`{"sequence":1}`)) {
		t.Fatal("first enqueue should succeed")
	}
	if client.Enqueue([]byte(`{"sequence":2}`)) {
		t.Fatal("second enqueue should be evicted")
	}
	evictions := registry.Evictions()
	if len(evictions) != 1 || evictions[0].Reason != "slow_consumer" {
		t.Fatalf("unexpected evictions: %+v", evictions)
	}
	if registry.Len() != 0 {
		t.Fatalf("evicted client remained registered: %d", registry.Len())
	}
}

func TestConflateLatestKeepsNewestFrame(t *testing.T) {
	registry := NewRegistry()
	serverConn, clientConn := newFakeConn()
	defer clientConn.Close()
	client := registry.NewClient("ticker", serverConn, PolicyConfig{Policy: PolicyConflateLatest, QueueSize: 1})
	if !client.Enqueue([]byte(`{"price":1}`)) || !client.Enqueue([]byte(`{"price":2}`)) {
		t.Fatal("conflate enqueue failed")
	}
	if got := string(<-client.send); got != `{"price":2}` {
		t.Fatalf("expected newest frame, got %s", got)
	}
}

func TestRegistryRemovesNormallyClosedClient(t *testing.T) {
	registry := NewRegistry()
	serverConn, clientConn := newFakeConn()
	client := registry.NewClient("marketdata", serverConn, PolicyConfig{})
	if registry.Len() != 1 {
		t.Fatal("client was not registered")
	}
	client.Close()
	if registry.Len() != 0 {
		t.Fatal("normally closed client remained registered")
	}
	_ = clientConn.Close()
}

func TestHertzAdaptorGorillaUpgrade(t *testing.T) {
	done := make(chan struct{})

	// ut.PerformRequest cannot complete a hijacked handshake, so use a real
	// listener through the standard transport lifecycle.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	hs := server.New(server.WithListener(ln), server.WithTransport(standard.NewTransporter))
	hs.NoHijackConnPool = true
	hs.KeepHijackedConns = true
	hs.GET("/ws", adaptor.HertzHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		up := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
		conn, err := up.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upgrade: %v", err)
			return
		}
		_ = conn.WriteMessage(websocket.TextMessage, []byte("ok"))
		<-ctxOrTimeout(done, 2*time.Second)
		_ = conn.Close()
	})))
	errCh := make(chan error, 1)
	go func() { errCh <- hs.Run() }()
	defer func() {
		close(done)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = hs.Shutdown(ctx)
		<-errCh
	}()

	url := "ws://" + ln.Addr().String() + "/ws"
	var conn *websocket.Conn
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		conn, _, err = websocket.DefaultDialer.Dial(url, nil)
		if err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	defer conn.Close()
	_, data, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("ReadMessage: %v", err)
	}
	if string(data) != "ok" {
		t.Fatalf("unexpected frame %q", data)
	}
}

func ctxOrTimeout(done <-chan struct{}, timeout time.Duration) <-chan struct{} {
	out := make(chan struct{})
	go func() {
		defer close(out)
		select {
		case <-done:
		case <-time.After(timeout):
		}
	}()
	return out
}

func newFakeConn() (Conn, net.Conn) {
	serverConn, clientConn := net.Pipe()
	return &fakeWSConn{Conn: serverConn}, clientConn
}

type fakeWSConn struct {
	net.Conn
}

func (f *fakeWSConn) ReadMessage() (int, []byte, error)         { return 0, nil, io.EOF }
func (f *fakeWSConn) WriteMessage(int, []byte) error            { return nil }
func (f *fakeWSConn) WriteControl(int, []byte, time.Time) error { return nil }
func (f *fakeWSConn) SetReadLimit(int64)                        {}
func (f *fakeWSConn) SetReadDeadline(t time.Time) error         { return nil }
func (f *fakeWSConn) SetPongHandler(func(string) error)         {}
func (f *fakeWSConn) SetWriteDeadline(t time.Time) error        { return nil }
func (f *fakeWSConn) RemoteAddr() net.Addr                      { return f.Conn.RemoteAddr() }
