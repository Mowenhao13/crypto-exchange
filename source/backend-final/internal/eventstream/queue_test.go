package eventstream

import (
	"context"
	"testing"
	"time"
)

func TestQueueFIFOAndBoundedCapacity(t *testing.T) {
	queue := New[int](2)
	if !queue.TryPublish(1) || !queue.TryPublish(2) {
		t.Fatal("initial publishes failed")
	}
	if queue.TryPublish(3) {
		t.Fatal("full queue accepted a value")
	}
	for want := 1; want <= 2; want++ {
		got, ok := queue.TryNext()
		if !ok || got != want {
			t.Fatalf("pop = (%d, %v), want (%d, true)", got, ok, want)
		}
	}
}

func TestQueueBlockingPublishResumesWhenSpaceAppears(t *testing.T) {
	queue := New[int](1)
	if !queue.TryPublish(1) {
		t.Fatal("seed publish failed")
	}

	published := make(chan bool, 1)
	go func() {
		published <- queue.PublishContext(context.Background(), 2)
	}()
	select {
	case <-published:
		t.Fatal("publisher did not block on a full queue")
	case <-time.After(10 * time.Millisecond):
	}

	if value, ok := queue.TryNext(); !ok || value != 1 {
		t.Fatalf("pop = (%d, %v)", value, ok)
	}
	select {
	case ok := <-published:
		if !ok {
			t.Fatal("publisher was canceled")
		}
	case <-time.After(time.Second):
		t.Fatal("publisher did not resume")
	}
}

func TestQueuePublishContextCancellationWhileFull(t *testing.T) {
	queue := New[int](1)
	if !queue.TryPublish(1) {
		t.Fatal("seed publish failed")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if queue.PublishContext(ctx, 2) {
		t.Fatal("canceled publisher queued a value")
	}
}

func TestQueuePublishContextRejectsCanceledContextBeforeEnqueue(t *testing.T) {
	queue := New[int](1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if queue.PublishContext(ctx, 1) {
		t.Fatal("canceled publisher queued into an empty queue")
	}
	if queue.Len() != 0 {
		t.Fatalf("queue length = %d, want 0", queue.Len())
	}
}

func TestQueueNextHonorsCanceledContext(t *testing.T) {
	queue := New[int](1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, ok := queue.Next(ctx); ok {
		t.Fatal("canceled consumer received a value")
	}
}

func TestQueueNextBeforeReturnsPublishedValue(t *testing.T) {
	queue := New[int](1)
	if !queue.TryPublish(7) {
		t.Fatal("publish failed")
	}
	value, ok := queue.NextBefore(context.Background(), time.Now().Add(time.Second))
	if !ok || value != 7 {
		t.Fatalf("NextBefore = (%d, %v), want (7, true)", value, ok)
	}
}

func TestQueueNextBeforeHonorsDeadline(t *testing.T) {
	queue := New[int](1)
	started := time.Now()
	if _, ok := queue.NextBefore(context.Background(), started.Add(10*time.Millisecond)); ok {
		t.Fatal("empty queue returned a value")
	}
	if elapsed := time.Since(started); elapsed < 5*time.Millisecond {
		t.Fatalf("returned before deadline: %s", elapsed)
	}
}
