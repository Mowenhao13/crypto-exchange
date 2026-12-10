package wal

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestFollowerReadsDurableRecordsAcrossSegments(t *testing.T) {
	dir := t.TempDir()
	log, err := Open(dir, Options{MaxSegmentBytes: 120})
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()

	future, err := log.AppendBatch(context.Background(), Batch{Payloads: [][]byte{
		[]byte("one"),
		[]byte("two"),
		[]byte("three"),
		[]byte("four"),
		[]byte("five"),
	}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := future.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := log.DurableIndex(); got != 5 {
		t.Fatalf("durable index=%d", got)
	}

	follower, err := NewFollower(dir, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer follower.Close()
	var records []Record
	applied, err := follower.Poll(
		context.Background(),
		3,
		func(record Record) error {
			records = append(records, record)
			return nil
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	if applied != 3 || follower.NextIndex() != 4 {
		t.Fatalf("applied=%d next=%d", applied, follower.NextIndex())
	}

	applied, err = follower.Poll(
		context.Background(),
		log.DurableIndex(),
		func(record Record) error {
			records = append(records, record)
			return nil
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	if applied != 2 || follower.NextIndex() != 6 {
		t.Fatalf("applied=%d next=%d", applied, follower.NextIndex())
	}
	if len(records) != 5 {
		t.Fatalf("records=%d", len(records))
	}
	for i, record := range records {
		if record.Index != uint64(i+1) {
			t.Fatalf("record %d index=%d", i, record.Index)
		}
		if got, want := string(record.Data), []string{"one", "two", "three", "four", "five"}[i]; got != want {
			t.Fatalf("record %d=%q want %q", i, got, want)
		}
	}
}

func TestFollowerWaitsForIncompleteActiveTail(t *testing.T) {
	dir := t.TempDir()
	log, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	future, err := log.AppendBatch(context.Background(), Batch{Payloads: [][]byte{[]byte("one")}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := future.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}

	paths, err := segmentPaths(dir)
	if err != nil {
		t.Fatal(err)
	}
	file, err := os.OpenFile(paths[len(paths)-1], os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.Write([]byte("partial")); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}

	follower, err := NewFollower(dir, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer follower.Close()
	applied, err := follower.Poll(context.Background(), 2, func(record Record) error {
		return fmt.Errorf("unexpected record %d", record.Index)
	})
	if err != nil {
		t.Fatal(err)
	}
	if applied != 0 || follower.NextIndex() != 2 {
		t.Fatalf("applied=%d next=%d", applied, follower.NextIndex())
	}
}

func TestFollowerSurvivesTruncatedOldSegments(t *testing.T) {
	dir := t.TempDir()
	log, err := Open(dir, Options{MaxSegmentBytes: 100})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 6; i++ {
		future, err := log.AppendBatch(
			context.Background(),
			Batch{Payloads: [][]byte{[]byte(fmt.Sprintf("record-%d", i))}},
		)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := future.Wait(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if err := log.TruncateBefore(5); err != nil {
		t.Fatal(err)
	}
	follower, err := NewFollower(filepath.Clean(dir), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer follower.Close()
	var indexes []uint64
	if _, err := follower.Poll(
		context.Background(),
		log.DurableIndex(),
		func(record Record) error {
			indexes = append(indexes, record.Index)
			return nil
		},
	); err != nil {
		t.Fatal(err)
	}
	if len(indexes) == 0 || indexes[0] < 5 {
		t.Fatalf("follower returned truncated indexes: %v", indexes)
	}
}

func TestFollowerObservesRotatedSegmentsAfterTail(t *testing.T) {
	dir := t.TempDir()
	log, err := Open(dir, Options{MaxSegmentBytes: 100})
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()

	appendRecord := func(payload string) {
		t.Helper()
		future, err := log.AppendBatch(
			context.Background(),
			Batch{Payloads: [][]byte{[]byte(payload)}},
		)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := future.Wait(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	appendRecord("one")

	follower, err := NewFollower(dir, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer follower.Close()
	first, err := follower.Poll(
		context.Background(),
		log.DurableIndex(),
		func(record Record) error {
			if string(record.Data) != "one" {
				t.Fatalf("first record=%q", record.Data)
			}
			return nil
		},
	)
	if err != nil || first != 1 {
		t.Fatalf("first applied=%d err=%v", first, err)
	}

	for i := 0; i < 5; i++ {
		appendRecord(fmt.Sprintf("later-%d", i))
	}
	var indexes []uint64
	applied, err := follower.Poll(
		context.Background(),
		log.DurableIndex(),
		func(record Record) error {
			indexes = append(indexes, record.Index)
			return nil
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	if applied != 5 || len(indexes) != 5 || indexes[0] != 2 || indexes[4] != 6 {
		t.Fatalf("applied=%d indexes=%v", applied, indexes)
	}
}

func TestFollowerObservesAppendAfterActiveTail(t *testing.T) {
	dir := t.TempDir()
	log, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()

	appendRecord := func(payload string) {
		t.Helper()
		future, err := log.AppendBatch(
			context.Background(),
			Batch{Payloads: [][]byte{[]byte(payload)}},
		)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := future.Wait(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	appendRecord("one")

	follower, err := NewFollower(dir, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer follower.Close()
	if _, err := follower.Poll(
		context.Background(),
		log.DurableIndex(),
		func(Record) error { return nil },
	); err != nil {
		t.Fatal(err)
	}

	appendRecord("two")
	var payloads []string
	applied, err := follower.Poll(
		context.Background(),
		log.DurableIndex(),
		func(record Record) error {
			payloads = append(payloads, string(record.Data))
			return nil
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	if applied != 1 || len(payloads) != 1 || payloads[0] != "two" {
		t.Fatalf("applied=%d payloads=%v", applied, payloads)
	}
}

func TestSealedDurableIndexExcludesActiveSegment(t *testing.T) {
	dir := t.TempDir()
	log, err := Open(dir, Options{MaxSegmentBytes: 100})
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	for i := 0; i < 8; i++ {
		future, err := log.AppendBatch(
			context.Background(),
			Batch{Payloads: [][]byte{[]byte(fmt.Sprintf("payload-%d", i))}},
		)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := future.Wait(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	durable, err := SealedDurableIndex(dir)
	if err != nil {
		t.Fatal(err)
	}
	if durable == 0 || durable >= log.DurableIndex() {
		t.Fatalf("sealed durable=%d active durable=%d", durable, log.DurableIndex())
	}
}
