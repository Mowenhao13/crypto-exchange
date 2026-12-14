package replication

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/command"
)

const (
	maxReplFrameBytes  = 1 << 20
	subscriberQueueCap = 4096
)

var ErrStaleEpoch = errors.New("replication: stale epoch fenced")

// Record is a sequenced command entry streamed from Primary to Standby.
type Record struct {
	Epoch      uint64       `json:"epoch"`
	SeqIndex   uint64       `json:"seq_index"`
	Symbol     string       `json:"symbol"`
	Kind       command.Kind `json:"kind"`
	OrderID    uint64       `json:"order_id"`
	UserID     int64        `json:"user_id"`
	Bid        bool         `json:"bid"`
	PriceTicks int64        `json:"price_ticks"`
	QtyLots    int64        `json:"qty_lots"`
}

// Broadcaster streams committed WAL records to Standby replicas without blocking the Primary hot path.
type Broadcaster struct {
	mu          sync.Mutex
	history     []Record
	subscribers map[chan Record]struct{}
	listener    net.Listener
	closed      atomic.Bool
	wg          sync.WaitGroup
}

func NewBroadcaster() *Broadcaster {
	return &Broadcaster{
		subscribers: make(map[chan Record]struct{}),
	}
}

func (b *Broadcaster) Serve(ln net.Listener) error {
	b.mu.Lock()
	b.listener = ln
	b.mu.Unlock()

	for {
		conn, err := ln.Accept()
		if err != nil {
			if b.closed.Load() || errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}
		b.wg.Add(1)
		go func(c net.Conn) {
			defer b.wg.Done()
			b.serveConn(c)
		}(conn)
	}
}

func (b *Broadcaster) Close() error {
	b.closed.Store(true)
	b.mu.Lock()
	ln := b.listener
	for ch := range b.subscribers {
		close(ch)
		delete(b.subscribers, ch)
	}
	b.mu.Unlock()
	var err error
	if ln != nil {
		err = ln.Close()
	}
	b.wg.Wait()
	return err
}

// Publish appends rec to the in-memory catch-up log and fans out non-blockingly to connected Standbys.
func (b *Broadcaster) Publish(rec Record) {
	b.mu.Lock()
	b.history = append(b.history, rec)
	for ch := range b.subscribers {
		select {
		case ch <- rec:
		default:
			// Slow standby drops from live stream; it will reconnect and catch up.
		}
	}
	b.mu.Unlock()
}

func (b *Broadcaster) serveConn(conn net.Conn) {
	defer conn.Close()

	ch := make(chan Record, subscriberQueueCap)
	b.mu.Lock()
	snapshot := make([]Record, len(b.history))
	copy(snapshot, b.history)
	if !b.closed.Load() {
		b.subscribers[ch] = struct{}{}
	}
	b.mu.Unlock()

	defer func() {
		b.mu.Lock()
		if _, ok := b.subscribers[ch]; ok {
			delete(b.subscribers, ch)
			close(ch)
		}
		b.mu.Unlock()
	}()

	for _, rec := range snapshot {
		if err := writeRecord(conn, rec); err != nil {
			return
		}
	}
	for rec := range ch {
		if err := writeRecord(conn, rec); err != nil {
			return
		}
	}
}

// EpochApplier validates epoch monotonicity and applies sequenced records on a Standby replica.
type EpochApplier struct {
	mu           sync.Mutex
	highestEpoch uint64
	lastSeqIndex uint64
	applyFn      func(Record) error
}

func NewEpochApplier(applyFn func(Record) error) *EpochApplier {
	return &EpochApplier{applyFn: applyFn}
}

// Apply enforces Epoch Fencing: records from an older Epoch than highestEpoch are rejected.
// Duplicate SeqIndex within the same or older epoch is idempotently ignored.
func (a *EpochApplier) Apply(rec Record) error {
	a.mu.Lock()
	defer a.mu.Unlock()

	if rec.Epoch < a.highestEpoch {
		return fmt.Errorf("%w: got epoch %d < accepted %d", ErrStaleEpoch, rec.Epoch, a.highestEpoch)
	}
	if rec.Epoch > a.highestEpoch {
		a.highestEpoch = rec.Epoch
	}
	if rec.SeqIndex <= a.lastSeqIndex {
		return nil
	}
	if a.applyFn != nil {
		if err := a.applyFn(rec); err != nil {
			return err
		}
	}
	a.lastSeqIndex = rec.SeqIndex
	return nil
}

func (a *EpochApplier) State() (highestEpoch, lastSeq uint64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.highestEpoch, a.lastSeqIndex
}

// Follow connects to addr and streams records into applier until ctx is cancelled.
func Follow(ctx context.Context, addr string, applier *EpochApplier) error {
	dialer := net.Dialer{Timeout: 2 * time.Second}
	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return err
	}
	defer conn.Close()

	go func() {
		<-ctx.Done()
		_ = conn.Close()
	}()

	br := bufio.NewReaderSize(conn, 64<<10)
	for {
		rec, err := readRecord(br)
		if err != nil {
			return err
		}
		if err := applier.Apply(rec); err != nil {
			return err
		}
	}
}

func writeRecord(w io.Writer, rec Record) error {
	payload, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	if len(payload) > maxReplFrameBytes {
		return fmt.Errorf("replication: frame %d exceeds limit", len(payload))
	}
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(payload)))
	_ = w.(net.Conn).SetWriteDeadline(time.Now().Add(3 * time.Second))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	_, err = w.Write(payload)
	return err
}

func readRecord(r *bufio.Reader) (Record, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return Record{}, err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if n == 0 || n > maxReplFrameBytes {
		return Record{}, fmt.Errorf("replication: invalid frame %d", n)
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		return Record{}, err
	}
	var rec Record
	err := json.Unmarshal(buf, &rec)
	return rec, err
}
