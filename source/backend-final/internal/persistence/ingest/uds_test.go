package ingest

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/wal"
)

func TestReadBatchResponseDoesNotAllocatePerSuccessfulItem(t *testing.T) {
	const count = 1_024
	results := make([]AppendResult, count)
	for i := range results {
		results[i].Index = uint64(i + 1)
	}
	var encoded bytes.Buffer
	if err := writeBatchResponse(&encoded, results, nil); err != nil {
		t.Fatal(err)
	}
	frame := append([]byte(nil), encoded.Bytes()...)
	var readErr error
	allocations := testing.AllocsPerRun(20, func() {
		_, readErr = readBatchResponse(bytes.NewReader(frame))
	})
	if readErr != nil {
		t.Fatal(readErr)
	}
	if allocations > 8 {
		t.Fatalf("readBatchResponse allocated %.1f objects for %d successful results", allocations, count)
	}
}

type orderedBatchAppender struct {
	mu       sync.Mutex
	payloads [][]byte
}

type bufferedBatchAppender struct{}

func (a *bufferedBatchAppender) Append(ctx context.Context, payload []byte) (uint64, error) {
	results, err := a.AppendBatch(ctx, [][]byte{payload})
	if err != nil {
		return 0, err
	}
	return results[0].Index, results[0].Err
}

func (a *bufferedBatchAppender) AppendBatch(
	ctx context.Context,
	payloads [][]byte,
) ([]AppendResult, error) {
	return a.AppendBatchInto(ctx, payloads, nil)
}

func (a *bufferedBatchAppender) AppendBatchInto(
	_ context.Context,
	payloads [][]byte,
	results []AppendResult,
) ([]AppendResult, error) {
	if cap(results) < len(payloads) {
		results = make([]AppendResult, len(payloads))
	} else {
		results = results[:len(payloads)]
	}
	for i := range results {
		results[i] = AppendResult{Index: uint64(i + 1)}
		if (i+len(payloads))%7 == 0 {
			results[i].Err = fmt.Errorf("item %d rejected with a variable-length message", i)
		}
	}
	return results, nil
}

type deadlineBatchAppender struct {
	deadlines chan time.Time
}

func (a *deadlineBatchAppender) Append(ctx context.Context, payload []byte) (uint64, error) {
	results, err := a.AppendBatch(ctx, [][]byte{payload})
	if err != nil {
		return 0, err
	}
	return results[0].Index, results[0].Err
}

func (a *deadlineBatchAppender) AppendBatch(
	ctx context.Context,
	payloads [][]byte,
) ([]AppendResult, error) {
	deadline, _ := ctx.Deadline()
	select {
	case a.deadlines <- deadline:
	default:
	}
	results := make([]AppendResult, len(payloads))
	for i := range results {
		results[i].Index = uint64(i + 1)
	}
	return results, nil
}

func (a *orderedBatchAppender) Append(_ context.Context, payload []byte) (uint64, error) {
	results, err := a.AppendBatch(context.Background(), [][]byte{payload})
	if err != nil {
		return 0, err
	}
	return results[0].Index, results[0].Err
}

func (a *orderedBatchAppender) AppendBatch(
	_ context.Context,
	payloads [][]byte,
) ([]AppendResult, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	results := make([]AppendResult, len(payloads))
	for i := range payloads {
		a.payloads = append(a.payloads, append([]byte(nil), payloads[i]...))
		results[i] = AppendResult{Index: uint64(len(a.payloads))}
	}
	return results, nil
}

func TestUnixSocketOrderedBatchPreservesPayloadOrder(t *testing.T) {
	appender := &orderedBatchAppender{}
	socketPath := filepath.Join(t.TempDir(), "ingest.sock")
	server, err := NewServer(socketPath, appender)
	if err != nil {
		t.Fatal(err)
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve() }()

	client := &Client{Path: socketPath}
	payloads := [][]byte{[]byte("first"), []byte("second"), []byte("third")}
	results, err := client.AppendBatch(context.Background(), payloads)
	if err != nil {
		t.Fatal(err)
	}
	_ = client.Close()
	if len(results) != len(payloads) {
		t.Fatalf("results=%d want=%d", len(results), len(payloads))
	}
	for i := range results {
		if results[i].Err != nil {
			t.Fatalf("result %d: %v", i, results[i].Err)
		}
		if results[i].Index != uint64(i+1) {
			t.Fatalf("result %d index=%d want=%d", i, results[i].Index, i+1)
		}
	}
	appender.mu.Lock()
	if len(appender.payloads) != len(payloads) {
		appender.mu.Unlock()
		t.Fatalf("payloads=%d want=%d", len(appender.payloads), len(payloads))
	}
	for i := range payloads {
		if string(appender.payloads[i]) != string(payloads[i]) {
			appender.mu.Unlock()
			t.Fatalf("payload %d=%q want=%q", i, appender.payloads[i], payloads[i])
		}
	}
	appender.mu.Unlock()
	if err := server.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-serveDone; err != nil {
		t.Fatal(err)
	}
}

func TestUnixSocketReusesBatchRequestAndResponseBuffers(t *testing.T) {
	socketPath := filepath.Join(t.TempDir(), "ingest.sock")
	server, err := NewServer(socketPath, &bufferedBatchAppender{})
	if err != nil {
		t.Fatal(err)
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve() }()
	defer func() {
		if err := server.Close(); err != nil {
			t.Fatal(err)
		}
		if err := <-serveDone; err != nil {
			t.Fatal(err)
		}
	}()

	client := &Client{Path: socketPath}
	defer client.Close()
	var results []AppendResult
	for iteration := 0; iteration < 200; iteration++ {
		count := 1 + (iteration*37)%257
		payloads := make([][]byte, count)
		for i := range payloads {
			payloads[i] = []byte("payload")
		}
		results, err = client.AppendBatchInto(context.Background(), payloads, results)
		if err != nil {
			t.Fatalf("iteration %d count %d: %v", iteration, count, err)
		}
		if len(results) != count {
			t.Fatalf("iteration %d results=%d want=%d", iteration, len(results), count)
		}
		for i := range results {
			if results[i].Index != uint64(i+1) {
				t.Fatalf("iteration %d result[%d] index=%d want=%d", iteration, i, results[i].Index, i+1)
			}
		}
	}
}

func TestUnixSocketBatchPropagatesClientDeadline(t *testing.T) {
	appender := &deadlineBatchAppender{deadlines: make(chan time.Time, 1)}
	socketPath := filepath.Join(t.TempDir(), "ingest.sock")
	server, err := NewServer(socketPath, appender)
	if err != nil {
		t.Fatal(err)
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve() }()
	defer func() {
		_ = server.Close()
		<-serveDone
	}()

	client := &Client{Path: socketPath}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	if _, err := client.AppendBatch(ctx, [][]byte{[]byte("timeout")}); err != nil {
		t.Fatal(err)
	}
	select {
	case deadline := <-appender.deadlines:
		remaining := time.Until(deadline)
		if remaining <= 0 || remaining > 500*time.Millisecond {
			t.Fatalf("server deadline remaining=%s", remaining)
		}
	case <-time.After(time.Second):
		t.Fatal("server did not receive a deadline")
	}
}

func TestUnixSocketClientsConvergeOnGroupWriter(t *testing.T) {
	const (
		clients         = 16
		writesPerClient = 8
	)

	walDir := t.TempDir()
	log, err := wal.Open(walDir, wal.Options{MaxSegmentBytes: 16 << 10})
	if err != nil {
		t.Fatal(err)
	}
	writer, err := wal.NewGroupWriter(log, wal.GroupOptions{
		MaxBatch: 64,
		MaxDelay: 2 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	socketPath := filepath.Join(t.TempDir(), "ingest.sock")
	server, err := NewServer(socketPath, writer)
	if err != nil {
		t.Fatal(err)
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve() }()

	indexes := make(chan uint64, clients*writesPerClient)
	var waitGroup sync.WaitGroup
	waitGroup.Add(clients)
	for clientID := 0; clientID < clients; clientID++ {
		clientID := clientID
		go func() {
			defer waitGroup.Done()
			client := &Client{Path: socketPath}
			defer client.Close()
			for writeID := 0; writeID < writesPerClient; writeID++ {
				index, err := client.Append(
					context.Background(),
					[]byte(fmt.Sprintf("client-%02d-write-%02d", clientID, writeID)),
				)
				if err != nil {
					t.Errorf("append: %v", err)
					return
				}
				indexes <- index
			}
		}()
	}
	waitGroup.Wait()
	close(indexes)

	batches, records := writer.Stats()
	if batches == 0 || records != clients*writesPerClient {
		t.Fatalf("batches=%d records=%d", batches, records)
	}
	if err := server.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-serveDone; err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}

	seen := make(map[uint64]bool, clients*writesPerClient)
	for index := range indexes {
		if seen[index] {
			t.Fatalf("duplicate index %d", index)
		}
		seen[index] = true
	}
	if len(seen) != clients*writesPerClient {
		t.Fatalf("got %d unique indexes", len(seen))
	}

	reopened, err := wal.Open(walDir, wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	count := 0
	if err := reopened.Iterate(func(record wal.Record) error {
		count++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if count != clients*writesPerClient {
		t.Fatalf("replayed %d records", count)
	}
}

func TestUnixSocketRejectsCorruptFrame(t *testing.T) {
	log, err := wal.Open(t.TempDir(), wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	writer, err := wal.NewGroupWriter(log, wal.GroupOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	socketPath := filepath.Join(t.TempDir(), "ingest.sock")
	server, err := NewServer(socketPath, writer)
	if err != nil {
		t.Fatal(err)
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve() }()
	defer func() {
		_ = server.Close()
		<-serveDone
	}()

	conn, err := net.Dial("unix", socketPath)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	frame := make([]byte, 16+4)
	binary.LittleEndian.PutUint32(frame[0:4], requestMagic)
	binary.LittleEndian.PutUint16(frame[4:6], requestVersion)
	binary.LittleEndian.PutUint16(frame[6:8], requestHeaderSize)
	binary.LittleEndian.PutUint32(frame[8:12], 4)
	binary.LittleEndian.PutUint32(frame[12:16], 1)
	copy(frame[16:], []byte("data"))
	if _, err := conn.Write(frame); err != nil {
		t.Fatal(err)
	}
	status, _, message, err := readResponse(conn)
	if err != nil {
		t.Fatal(err)
	}
	if status != 1 || message == "" {
		t.Fatalf("status=%d message=%q", status, message)
	}
}

func TestClientRejectsOversizedPayload(t *testing.T) {
	client := &Client{Path: filepath.Join(t.TempDir(), "unused.sock")}
	_, err := client.Append(context.Background(), make([]byte, maxPayloadSize+1))
	if !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("expected invalid frame, got %v", err)
	}
}

func BenchmarkUnixSocketAppend(b *testing.B) {
	log, err := wal.Open(b.TempDir(), wal.Options{MaxSegmentBytes: 64 << 20})
	if err != nil {
		b.Fatal(err)
	}
	writer, err := wal.NewGroupWriter(log, wal.GroupOptions{
		MaxBatch: 128,
		MaxDelay: time.Millisecond,
	})
	if err != nil {
		b.Fatal(err)
	}
	socketPath := filepath.Join(b.TempDir(), "ingest.sock")
	server, err := NewServer(socketPath, writer)
	if err != nil {
		b.Fatal(err)
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve() }()

	payload := []byte("benchmark-payload")
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		client := &Client{Path: socketPath}
		defer client.Close()
		for pb.Next() {
			if _, err := client.Append(context.Background(), payload); err != nil {
				b.Error(err)
				return
			}
		}
	})
	b.StopTimer()
	if err := server.Close(); err != nil {
		b.Fatal(err)
	}
	if err := <-serveDone; err != nil {
		b.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		b.Fatal(err)
	}
	if err := log.Close(); err != nil {
		b.Fatal(err)
	}
}
