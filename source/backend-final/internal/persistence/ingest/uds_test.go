package ingest

import (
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
