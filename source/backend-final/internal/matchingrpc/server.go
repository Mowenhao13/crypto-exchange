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

// Handler processes an epoch-validated request on the matching-core shard.
type Handler func(ctx context.Context, req Request) Response

// Server serves cross-process matching commands over TCP or Unix domain sockets
// with bounded in-flight admission and Epoch Fencing.
type Server struct {
	handler     Handler
	maxInFlight int
	sem         chan struct{}
	epoch       atomic.Uint64
	isLeader    atomic.Bool

	mu       sync.Mutex
	listener net.Listener
	closed   atomic.Bool
	wg       sync.WaitGroup
}

func NewServer(maxInFlight int, handler Handler) *Server {
	if maxInFlight <= 0 {
		maxInFlight = 4096
	}
	return &Server{
		handler:     handler,
		maxInFlight: maxInFlight,
		sem:         make(chan struct{}, maxInFlight),
	}
}

// SetLeadership updates the shard's current leader status and fencing epoch.
func (s *Server) SetLeadership(leader bool, epoch uint64) {
	s.epoch.Store(epoch)
	s.isLeader.Store(leader)
}

func (s *Server) CurrentEpoch() uint64 { return s.epoch.Load() }
func (s *Server) IsLeader() bool       { return s.isLeader.Load() }

// Serve accepts connections from ln until Close is called.
func (s *Server) Serve(ln net.Listener) error {
	s.mu.Lock()
	s.listener = ln
	s.mu.Unlock()

	for {
		conn, err := ln.Accept()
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

func (s *Server) Close() error {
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

func (s *Server) serveConn(conn net.Conn) {
	defer conn.Close()
	br := bufio.NewReaderSize(conn, 64<<10)
	var writeMu sync.Mutex

	for {
		var req Request
		if err := readFrame(br, &req); err != nil {
			return
		}

		resp := s.handleOne(req)
		writeMu.Lock()
		_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
		err := writeFrame(conn, resp)
		writeMu.Unlock()
		if err != nil {
			return
		}
	}
}

func (s *Server) handleOne(req Request) Response {
	curEpoch := s.epoch.Load()
	if !s.isLeader.Load() {
		return Response{
			RequestID:    req.RequestID,
			Status:       StatusNotLeader,
			CurrentEpoch: curEpoch,
			Error:        ErrNotLeader.Error(),
		}
	}
	if req.ExpectedEpoch != 0 && req.ExpectedEpoch != curEpoch {
		return Response{
			RequestID:    req.RequestID,
			Status:       StatusEpochMismatch,
			CurrentEpoch: curEpoch,
			Error:        ErrEpochMismatch.Error(),
		}
	}

	select {
	case s.sem <- struct{}{}:
		defer func() { <-s.sem }()
	default:
		return Response{
			RequestID:    req.RequestID,
			Status:       StatusOverloaded,
			CurrentEpoch: curEpoch,
			Error:        ErrOverloaded.Error(),
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp := s.handler(ctx, req)
	resp.RequestID = req.RequestID
	if resp.CurrentEpoch == 0 {
		resp.CurrentEpoch = curEpoch
	}
	return resp
}
