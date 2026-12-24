package marketdata

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

const marketSubscriberSize = 4096

// MarketServer streams canonical public market events from matching-core to
// market-data consumers. It is separate from WAL replication.
type MarketServer struct {
	stream   *Stream
	mu       sync.Mutex
	listener net.Listener
	closed   atomic.Bool
	wg       sync.WaitGroup
}

func NewMarketServer(stream *Stream) *MarketServer {
	return &MarketServer{stream: stream}
}

func (s *MarketServer) Serve(listener net.Listener) error {
	s.mu.Lock()
	s.listener = listener
	s.mu.Unlock()
	for {
		conn, err := listener.Accept()
		if err != nil {
			if s.closed.Load() || errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}
		s.wg.Add(1)
		go func(c net.Conn) {
			defer s.wg.Done()
			s.serveConn(c)
		}(conn)
	}
}

func (s *MarketServer) Close() error {
	s.closed.Store(true)
	s.mu.Lock()
	ln := s.listener
	s.mu.Unlock()
	var err error
	if ln != nil {
		err = ln.Close()
	}
	s.wg.Wait()
	return err
}

func (s *MarketServer) serveConn(conn net.Conn) {
	defer conn.Close()
	ch, history, closeFn, err := s.stream.Subscribe(marketSubscriberSize)
	if err != nil {
		return
	}
	defer closeFn()
	for _, event := range history {
		if err := writeStreamEvent(conn, event); err != nil {
			return
		}
	}
	for event := range ch {
		if err := writeStreamEvent(conn, event); err != nil {
			return
		}
	}
}

func writeStreamEvent(w io.Writer, event StreamEvent) error {
	payload, err := json.Marshal(event)
	if err != nil {
		return err
	}
	if len(payload) > maxStreamFrameBytes {
		return fmt.Errorf("marketdata: stream frame too large")
	}
	var header [4]byte
	binary.BigEndian.PutUint32(header[:], uint32(len(payload)))
	if conn, ok := w.(net.Conn); ok {
		_ = conn.SetWriteDeadline(time.Now().Add(3 * time.Second))
	}
	if _, err := w.Write(header[:]); err != nil {
		return err
	}
	_, err = w.Write(payload)
	return err
}
