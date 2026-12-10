package wal

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
)

func TestWALAppendBatchAndReopen(t *testing.T) {
	dir := t.TempDir()
	timestamp := time.Unix(1_700_000_000, 123)
	log, err := Open(dir, Options{Now: func() time.Time { return timestamp }})
	if err != nil {
		t.Fatal(err)
	}

	payloads := [][]byte{[]byte("alpha"), []byte("beta"), []byte("gamma")}
	indexes, err := appendBatchAndWait(context.Background(), log, payloads)
	if err != nil {
		t.Fatal(err)
	}
	assertEqual(t, indexes, []uint64{1, 2, 3})
	payloads[0][0] = 'X'
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()

	var records []Record
	if err := reopened.Iterate(func(record Record) error {
		records = append(records, record)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	assertEqual(t, len(records), 3)
	assertEqual(t, string(records[0].Data), "alpha")
	assertEqual(t, string(records[1].Data), "beta")
	assertEqual(t, string(records[2].Data), "gamma")
	assertEqual(t, records[0].Timestamp, timestamp.UnixNano())
	last, err := reopened.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	assertEqual(t, last, uint64(3))
}

func TestWALAppendFutureCompletesAfterSyncAndReleasesOnce(t *testing.T) {
	syncStarted := make(chan struct{})
	allowSync := make(chan struct{})
	var startOnce sync.Once
	var releases atomic.Int32

	log, err := Open(t.TempDir(), Options{
		syncFile: func(file *os.File) error {
			startOnce.Do(func() {
				close(syncStarted)
			})
			<-allowSync
			return syncData(file)
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	future, err := log.AppendBatch(context.Background(), Batch{
		Payloads: [][]byte{[]byte("alpha"), []byte("beta")},
		Release: func(error) {
			releases.Add(1)
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-syncStarted:
	case <-time.After(time.Second):
		t.Fatal("writer did not start fdatasync")
	}
	select {
	case <-future.Done():
		t.Fatal("future completed before fdatasync returned")
	default:
	}

	close(allowSync)
	indexes, err := future.Wait(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	assertEqual(t, indexes, []uint64{1, 2})
	if got := releases.Load(); got != 1 {
		t.Fatalf("release calls = %d, want 1", got)
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	if got := releases.Load(); got != 1 {
		t.Fatalf("release calls after close = %d, want 1", got)
	}
}

func TestWALCloseDrainsAcceptedFutures(t *testing.T) {
	log, err := Open(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}

	const batches = 20
	futures := make([]*AppendFuture, batches)
	for i := range futures {
		future, err := log.AppendBatch(context.Background(), Batch{
			Payloads: [][]byte{[]byte(fmt.Sprintf("record-%02d", i))},
		})
		if err != nil {
			t.Fatal(err)
		}
		futures[i] = future
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}

	for i, future := range futures {
		indexes, err := future.Wait(context.Background())
		if err != nil {
			t.Fatalf("future %d: %v", i, err)
		}
		assertEqual(t, indexes, []uint64{uint64(i + 1)})
	}
}

func TestWALSyncFailureFailsAcceptedFutures(t *testing.T) {
	syncStarted := make(chan struct{})
	allowSync := make(chan struct{})
	var startOnce sync.Once
	syncErr := errors.New("injected sync failure")

	log, err := Open(t.TempDir(), Options{
		syncFile: func(*os.File) error {
			startOnce.Do(func() {
				close(syncStarted)
			})
			<-allowSync
			return syncErr
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	first, err := log.AppendBatch(context.Background(), Batch{
		Payloads: [][]byte{[]byte("first")},
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-syncStarted:
	case <-time.After(time.Second):
		t.Fatal("writer did not start fdatasync")
	}
	second, err := log.AppendBatch(context.Background(), Batch{
		Payloads: [][]byte{[]byte("second")},
	})
	if err != nil {
		t.Fatal(err)
	}
	close(allowSync)

	if _, err := first.Wait(context.Background()); !errors.Is(err, syncErr) {
		t.Fatalf("first future error = %v", err)
	}
	if _, err := second.Wait(context.Background()); !errors.Is(err, syncErr) {
		t.Fatalf("second future error = %v", err)
	}
	select {
	case <-log.failed:
	case <-time.After(time.Second):
		t.Fatal("writer did not publish failed state")
	}
	if _, err := log.AppendBatch(context.Background(), Batch{
		Payloads: [][]byte{[]byte("late")},
	}); !errors.Is(err, syncErr) {
		t.Fatalf("append after failure error = %v", err)
	}
	if err := log.Close(); !errors.Is(err, syncErr) {
		t.Fatalf("close error = %v", err)
	}
}

func TestWALWriteQueueAppliesContextBackpressure(t *testing.T) {
	syncStarted := make(chan struct{})
	allowSync := make(chan struct{})
	var startOnce sync.Once

	log, err := Open(t.TempDir(), Options{
		WriteQueueSize: 1,
		syncFile: func(file *os.File) error {
			startOnce.Do(func() {
				close(syncStarted)
			})
			<-allowSync
			return syncData(file)
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	first, err := log.Append(context.Background(), []byte("first"))
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-syncStarted:
	case <-time.After(time.Second):
		t.Fatal("writer did not start fdatasync")
	}
	second, err := log.Append(context.Background(), []byte("second"))
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := log.Append(ctx, []byte("third")); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("full queue append error = %v", err)
	}

	close(allowSync)
	if _, err := first.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := second.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestWALDetailedStatsTrackSyncAndCoalescing(t *testing.T) {
	syncStarted := make(chan struct{})
	allowSync := make(chan struct{})
	var startOnce sync.Once

	log, err := Open(t.TempDir(), Options{
		syncFile: func(file *os.File) error {
			startOnce.Do(func() {
				close(syncStarted)
			})
			<-allowSync
			return syncData(file)
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	futures := make([]*AppendFuture, 0, 3)
	for _, payload := range []string{"first", "second", "third"} {
		future, err := log.Append(context.Background(), []byte(payload))
		if err != nil {
			t.Fatal(err)
		}
		futures = append(futures, future)
		if len(futures) == 1 {
			select {
			case <-syncStarted:
			case <-time.After(time.Second):
				t.Fatal("writer did not start first sync")
			}
		}
	}
	close(allowSync)
	for _, future := range futures {
		if _, err := future.Wait(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}

	stats := log.DetailedStats()
	if stats.Batches != 2 || stats.Records != 3 || stats.Requests != 3 {
		t.Fatalf(
			"batches=%d records=%d requests=%d",
			stats.Batches,
			stats.Records,
			stats.Requests,
		)
	}
	if stats.CoalescedRequests != 1 {
		t.Fatalf("coalesced requests=%d, want 1", stats.CoalescedRequests)
	}
	if stats.SyncCalls < 2 || stats.WriteCalls < 2 {
		t.Fatalf("sync calls=%d write calls=%d", stats.SyncCalls, stats.WriteCalls)
	}
	if stats.MaxQueueDepth < 2 {
		t.Fatalf("max queue depth=%d, want at least 2", stats.MaxQueueDepth)
	}
}

func TestWALSkipIndexesStillPersists(t *testing.T) {
	dir := t.TempDir()
	log, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	future, err := log.AppendBatch(context.Background(), Batch{
		Payloads:    [][]byte{[]byte("payload")},
		SkipIndexes: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	indexes, err := future.Wait(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(indexes) != 0 {
		t.Fatalf("indexes=%v, want none", indexes)
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	count := 0
	if err := reopened.Iterate(func(record Record) error {
		count++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("replayed records=%d, want 1", count)
	}
}

func TestWALInlineModeUsesFutureWithoutWriterGoroutine(t *testing.T) {
	log, err := Open(t.TempDir(), Options{WriteMode: WriteModeInline})
	if err != nil {
		t.Fatal(err)
	}
	future, err := log.AppendBatch(context.Background(), Batch{
		Payloads: [][]byte{[]byte("inline")},
	})
	if err != nil {
		t.Fatal(err)
	}
	indexes, err := future.Wait(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	assertEqual(t, indexes, []uint64{1})
	batches, records := log.Stats()
	if batches != 1 || records != 1 {
		t.Fatalf("stats batches=%d records=%d", batches, records)
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestWALInlineModePropagatesSyncFailure(t *testing.T) {
	syncErr := errors.New("inline sync failure")
	log, err := Open(t.TempDir(), Options{
		WriteMode: WriteModeInline,
		syncFile: func(*os.File) error {
			return syncErr
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	future, err := log.Append(context.Background(), []byte("inline"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := future.Wait(context.Background()); !errors.Is(err, syncErr) {
		t.Fatalf("future error = %v", err)
	}
	select {
	case <-log.failed:
	case <-time.After(time.Second):
		t.Fatal("inline WAL did not publish failed state")
	}
	if err := log.Close(); !errors.Is(err, syncErr) {
		t.Fatalf("close error = %v", err)
	}
}

func TestWALRotatesSegmentsAndReplaysInOrder(t *testing.T) {
	dir := t.TempDir()
	log, err := Open(dir, Options{MaxSegmentBytes: 80})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		payload := bytes.Repeat([]byte{byte(i)}, 16)
		if _, err := appendAndWait(context.Background(), log, payload); err != nil {
			t.Fatal(err)
		}
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}

	paths, err := filepath.Glob(filepath.Join(dir, "*.wal"))
	if err != nil {
		t.Fatal(err)
	}
	if len(paths) < 2 {
		t.Fatalf("expected segment rotation, got %v", paths)
	}

	reopened, err := Open(dir, Options{MaxSegmentBytes: 80})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()

	var indexes []uint64
	if err := reopened.Iterate(func(record Record) error {
		indexes = append(indexes, record.Index)
		if len(record.Data) != 16 {
			t.Fatalf("payload length = %d", len(record.Data))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	assertEqual(t, indexes, []uint64{1, 2, 3, 4, 5})

	indexes = nil
	if err := reopened.IterateFrom(4, func(record Record) error {
		indexes = append(indexes, record.Index)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	assertEqual(t, indexes, []uint64{4, 5})
}

func TestWALRepairsIncompleteTail(t *testing.T) {
	dir := t.TempDir()
	log, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := appendAndWait(context.Background(), log, []byte("durable")); err != nil {
		t.Fatal(err)
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}

	path := onlySegment(t, dir)
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	validSize := info.Size()
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.Write([]byte{0x43, 0x58, 0x57, 0x4c, 0x01}); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	repaired, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	assertEqual(t, repaired.Size(), validSize)

	var records []Record
	if err := reopened.Iterate(func(record Record) error {
		records = append(records, record)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	assertEqual(t, len(records), 1)
	assertEqual(t, string(records[0].Data), "durable")

	next, err := appendAndWait(context.Background(), reopened, []byte("after-repair"))
	if err != nil {
		t.Fatal(err)
	}
	assertEqual(t, next, uint64(2))
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestWALRejectsChecksumCorruption(t *testing.T) {
	dir := t.TempDir()
	log, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := appendAndWait(context.Background(), log, []byte("checksum-protected")); err != nil {
		t.Fatal(err)
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}

	path := onlySegment(t, dir)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] ^= 0xff
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}

	if _, err := Open(dir, Options{}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("expected corrupt record error, got %v", err)
	}
}

func TestWALIterateFrom(t *testing.T) {
	dir := t.TempDir()
	log, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	if _, err := appendBatchAndWait(
		context.Background(),
		log,
		[][]byte{[]byte("a"), []byte("b"), []byte("c"), []byte("d")},
	); err != nil {
		t.Fatal(err)
	}

	var records []Record
	if err := log.IterateFrom(3, func(record Record) error {
		records = append(records, record)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	assertEqual(t, len(records), 2)
	assertEqual(t, records[0].Index, uint64(3))
	assertEqual(t, records[1].Index, uint64(4))
}

func TestWALIterateFromStopsAcrossSegments(t *testing.T) {
	dir := t.TempDir()
	log, err := Open(dir, Options{MaxSegmentBytes: 256})
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	for i := 0; i < 100; i++ {
		if _, err := appendAndWait(
			context.Background(),
			log,
			[]byte(fmt.Sprintf("record-%03d", i)),
		); err != nil {
			t.Fatal(err)
		}
	}

	count := 0
	if err := log.IterateFrom(1, func(Record) error {
		count++
		return ErrStopIteration
	}); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("callback count=%d want=1", count)
	}
}

func TestWALIterateFromUsesRebuiltSparseCheckpoints(t *testing.T) {
	dir := t.TempDir()
	log, err := Open(dir, Options{MaxSegmentBytes: 64 << 10})
	if err != nil {
		t.Fatal(err)
	}
	payloads := make([][]byte, 1_000)
	for i := range payloads {
		payloads[i] = []byte("payload")
	}
	if _, err := appendBatchAndWait(context.Background(), log, payloads); err != nil {
		t.Fatal(err)
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	count := 0
	first := uint64(0)
	if err := reopened.IterateFrom(777, func(record Record) error {
		if count == 0 {
			first = record.Index
		}
		count++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if first != 777 || count != 224 {
		t.Fatalf("first=%d count=%d", first, count)
	}
}

func TestWALTruncateBeforeKeepsTailAndIndexContinuity(t *testing.T) {
	dir := t.TempDir()
	log, err := Open(dir, Options{MaxSegmentBytes: 120})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 10; i++ {
		if _, err := appendAndWait(
			context.Background(),
			log,
			[]byte(fmt.Sprintf("record-%02d", i)),
		); err != nil {
			t.Fatal(err)
		}
	}
	if err := log.TruncateBefore(6); err != nil {
		t.Fatal(err)
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(dir, Options{MaxSegmentBytes: 120})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	last, err := reopened.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	if last != 10 {
		t.Fatalf("last index = %d", last)
	}
	var indexes []uint64
	if err := reopened.IterateFrom(1, func(record Record) error {
		indexes = append(indexes, record.Index)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	assertEqual(t, indexes, []uint64{6, 7, 8, 9, 10})
	next, err := appendAndWait(context.Background(), reopened, []byte("after-truncate"))
	if err != nil {
		t.Fatal(err)
	}
	if next != 11 {
		t.Fatalf("next index = %d", next)
	}
}

func TestWALTruncateAllStillContinuesIndex(t *testing.T) {
	dir := t.TempDir()
	log, err := Open(dir, Options{MaxSegmentBytes: 100})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := appendBatchAndWait(
		context.Background(),
		log,
		[][]byte{[]byte("one"), []byte("two"), []byte("three")},
	); err != nil {
		t.Fatal(err)
	}
	if err := log.TruncateBefore(4); err != nil {
		t.Fatal(err)
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	last, err := reopened.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	if last != 3 {
		t.Fatalf("last index = %d", last)
	}
	next, err := appendAndWait(context.Background(), reopened, []byte("four"))
	if err != nil {
		t.Fatal(err)
	}
	if next != 4 {
		t.Fatalf("next index = %d", next)
	}
}

func TestWALRejectsCorruptBaseIndex(t *testing.T) {
	dir := t.TempDir()
	log, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := appendAndWait(context.Background(), log, []byte("one")); err != nil {
		t.Fatal(err)
	}
	if err := log.TruncateBefore(1); err != nil {
		t.Fatal(err)
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, baseIndexFile)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[0] ^= 0xff
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir, Options{}); !errors.Is(err, ErrInvalidBase) {
		t.Fatalf("expected invalid base, got %v", err)
	}
}

func TestWALDirectoryIsExclusive(t *testing.T) {
	dir := t.TempDir()
	first, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir, Options{}); !errors.Is(err, ErrLocked) {
		t.Fatalf("expected locked WAL, got %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestWALConcurrentBatchAppendsHaveUniqueIndexes(t *testing.T) {
	const (
		workers         = 16
		batches         = 10
		recordsPerBatch = 10
	)

	dir := t.TempDir()
	log, err := Open(dir, Options{MaxSegmentBytes: 8 << 10})
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()

	indexes := make(chan uint64, workers*batches*recordsPerBatch)
	var waitGroup sync.WaitGroup
	waitGroup.Add(workers)
	for worker := 0; worker < workers; worker++ {
		worker := worker
		go func() {
			defer waitGroup.Done()
			for batch := 0; batch < batches; batch++ {
				payloads := make([][]byte, recordsPerBatch)
				for i := range payloads {
					payloads[i] = []byte(fmt.Sprintf("%02d:%02d:%02d", worker, batch, i))
				}
				appended, err := appendBatchAndWait(context.Background(), log, payloads)
				if err != nil {
					t.Errorf("append batch: %v", err)
					return
				}
				for _, index := range appended {
					indexes <- index
				}
			}
		}()
	}
	waitGroup.Wait()
	close(indexes)

	seen := make(map[uint64]bool, workers*batches*recordsPerBatch)
	for index := range indexes {
		if seen[index] {
			t.Fatalf("duplicate index %d", index)
		}
		seen[index] = true
	}
	assertEqual(t, len(seen), workers*batches*recordsPerBatch)
	for index := uint64(1); index <= uint64(workers*batches*recordsPerBatch); index++ {
		if !seen[index] {
			t.Fatalf("missing index %d", index)
		}
	}
}

func TestWALConcurrentAppendFuturesAreLinearizable(t *testing.T) {
	const (
		workers     = 16
		perProducer = 20
	)

	log, err := Open(t.TempDir(), Options{MaxSegmentBytes: 8 << 10})
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()

	history := make([]porcupine.Operation, 0, workers*perProducer)
	var historyMu sync.Mutex
	var waitGroup sync.WaitGroup
	waitGroup.Add(workers)
	for worker := 0; worker < workers; worker++ {
		worker := worker
		go func() {
			defer waitGroup.Done()
			for i := 0; i < perProducer; i++ {
				call := time.Now().UnixNano()
				future, err := log.Append(
					context.Background(),
					[]byte(fmt.Sprintf("%02d:%02d", worker, i)),
				)
				if err != nil {
					t.Errorf("append: %v", err)
					return
				}
				indexes, err := future.Wait(context.Background())
				if err != nil {
					t.Errorf("wait: %v", err)
					return
				}
				ret := time.Now().UnixNano()
				historyMu.Lock()
				history = append(history, porcupine.Operation{
					ClientId: worker,
					Input:    struct{}{},
					Call:     call,
					Output:   indexes[0],
					Return:   ret,
				})
				historyMu.Unlock()
			}
		}()
	}
	waitGroup.Wait()

	model := porcupine.Model{
		Init: func() interface{} {
			return uint64(0)
		},
		Step: func(state interface{}, _ interface{}, output interface{}) (bool, interface{}) {
			current := state.(uint64)
			index := output.(uint64)
			if index != current+1 {
				return false, state
			}
			return true, index
		},
		Equal: func(left interface{}, right interface{}) bool {
			return left.(uint64) == right.(uint64)
		},
	}
	if result := porcupine.CheckOperationsTimeout(model, history, 5*time.Second); result != porcupine.Ok {
		t.Fatalf("concurrent append history is not linearizable: %s", result)
	}
}

func TestGroupWriterBatchesConcurrentAppends(t *testing.T) {
	const workers = 256

	dir := t.TempDir()
	log, err := Open(dir, Options{MaxSegmentBytes: 16 << 10})
	if err != nil {
		t.Fatal(err)
	}
	writer, err := NewGroupWriter(log, GroupOptions{MaxBatch: 64, MaxDelay: 5 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}

	indexes := make(chan uint64, workers)
	var waitGroup sync.WaitGroup
	waitGroup.Add(workers)
	for worker := 0; worker < workers; worker++ {
		worker := worker
		go func() {
			defer waitGroup.Done()
			index, err := writer.Append(context.Background(), []byte(fmt.Sprintf("payload-%03d", worker)))
			if err != nil {
				t.Errorf("append: %v", err)
				return
			}
			indexes <- index
		}()
	}
	waitGroup.Wait()
	close(indexes)
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	batches, records := writer.Stats()
	if batches == 0 || records != workers {
		t.Fatalf("batches=%d records=%d", batches, records)
	}
	seen := make(map[uint64]bool, workers)
	for index := range indexes {
		if seen[index] {
			t.Fatalf("duplicate index %d", index)
		}
		seen[index] = true
	}
	if len(seen) != workers {
		t.Fatalf("got %d unique indexes", len(seen))
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	count := 0
	if err := reopened.Iterate(func(record Record) error {
		count++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if count != workers {
		t.Fatalf("replayed %d records, want %d", count, workers)
	}
}

func TestGroupWriterCanceledAppendIsNotCommitted(t *testing.T) {
	log, err := Open(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	writer, err := NewGroupWriter(log, GroupOptions{})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := writer.Append(ctx, []byte("not-durable")); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context cancellation, got %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	last, err := log.LastIndex()
	if err != nil {
		t.Fatal(err)
	}
	if last != 0 {
		t.Fatalf("canceled append advanced WAL to %d", last)
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestGroupWriterRejectsAppendAfterClose(t *testing.T) {
	log, err := Open(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	writer, err := NewGroupWriter(log, GroupOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Append(context.Background(), []byte("late")); !errors.Is(err, ErrClosed) {
		t.Fatalf("expected closed error, got %v", err)
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
}

func BenchmarkGroupWriterAppend(b *testing.B) {
	log, err := Open(b.TempDir(), Options{MaxSegmentBytes: 64 << 20})
	if err != nil {
		b.Fatal(err)
	}
	writer, err := NewGroupWriter(log, GroupOptions{MaxBatch: 128, MaxDelay: time.Millisecond})
	if err != nil {
		b.Fatal(err)
	}

	payload := bytes.Repeat([]byte{0xab}, 64)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := writer.Append(context.Background(), payload); err != nil {
				b.Error(err)
				return
			}
		}
	})
	b.StopTimer()
	if err := writer.Close(); err != nil {
		b.Fatal(err)
	}
	if err := log.Close(); err != nil {
		b.Fatal(err)
	}
}

func BenchmarkWALAppendBatch(b *testing.B) {
	for _, batchSize := range []int{1, 64, 4_096} {
		batchSize := batchSize
		b.Run(fmt.Sprintf("batch-%d", batchSize), func(b *testing.B) {
			log, err := Open(b.TempDir(), Options{MaxSegmentBytes: 64 << 20})
			if err != nil {
				b.Fatal(err)
			}
			payload := bytes.Repeat([]byte{0xcd}, 64)
			payloads := make([][]byte, batchSize)
			for i := range payloads {
				payloads[i] = payload
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := appendBatchAndWait(context.Background(), log, payloads); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			if err := log.Close(); err != nil {
				b.Fatal(err)
			}
		})
	}
}

func appendAndWait(ctx context.Context, log *Log, payload []byte) (uint64, error) {
	future, err := log.Append(ctx, payload)
	if err != nil {
		return 0, err
	}
	indexes, err := future.Wait(ctx)
	if err != nil {
		return 0, err
	}
	return indexes[0], nil
}

func appendBatchAndWait(ctx context.Context, log *Log, payloads [][]byte) ([]uint64, error) {
	future, err := log.AppendBatch(ctx, Batch{Payloads: payloads})
	if err != nil {
		return nil, err
	}
	return future.Wait(ctx)
}

func onlySegment(t *testing.T, dir string) string {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(dir, "*.wal"))
	if err != nil {
		t.Fatal(err)
	}
	if len(paths) != 1 {
		t.Fatalf("expected one segment, got %v", paths)
	}
	return paths[0]
}

func assertEqual(t *testing.T, got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}
