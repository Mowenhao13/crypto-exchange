package sequencer

import (
	"testing"
	"time"
)

func TestMarketApplyQueueGrowsWrapsAndPreservesFIFO(t *testing.T) {
	queue := newMarketApplyQueue(32)

	for i := 0; i < 10; i++ {
		request := queue.acquire()
		request.index = uint64(i)
		if !queue.push(request) {
			t.Fatalf("push %d failed", i)
		}
	}
	for i := 0; i < 5; i++ {
		request, ok := queue.pop()
		if !ok || request.index != uint64(i) {
			t.Fatalf("pop %d = %+v, %v", i, request, ok)
		}
		queue.release(request)
	}

	for i := 10; i < 30; i++ {
		request := queue.acquire()
		request.index = uint64(i)
		if !queue.push(request) {
			t.Fatalf("push %d failed", i)
		}
	}
	if len(queue.entries) != 32 {
		t.Fatalf("queue capacity=%d want=32", len(queue.entries))
	}
	for i := 5; i < 30; i++ {
		request, ok := queue.pop()
		if !ok || request.index != uint64(i) {
			t.Fatalf("pop %d = %+v, %v", i, request, ok)
		}
		queue.release(request)
	}
	queue.close()
	if request, ok := queue.pop(); ok || request != nil {
		t.Fatalf("queue should be empty, got %+v", request)
	}
}

func TestMarketApplyQueueCloseDrainsAndReleasesBlockedProducer(t *testing.T) {
	queue := newMarketApplyQueue(2)
	defer queue.close()
	for i := 0; i < 2; i++ {
		request := queue.acquire()
		request.index = uint64(i)
		if !queue.push(request) {
			t.Fatalf("push %d failed", i)
		}
	}

	blocked := make(chan bool, 1)
	go func() {
		request := queue.acquire()
		request.index = 2
		blocked <- queue.push(request)
	}()
	select {
	case <-blocked:
		t.Fatal("producer did not apply queue backpressure")
	case <-time.After(10 * time.Millisecond):
	}
	queue.close()
	select {
	case ok := <-blocked:
		if ok {
			t.Fatal("closed queue accepted blocked producer")
		}
	case <-time.After(time.Second):
		t.Fatal("closed queue did not release blocked producer")
	}

	for i := 0; i < 2; i++ {
		request, ok := queue.pop()
		if !ok || request.index != uint64(i) {
			t.Fatalf("drain %d = %+v, %v", i, request, ok)
		}
		queue.release(request)
	}
	if request, ok := queue.pop(); ok || request != nil {
		t.Fatalf("drained queue returned %+v", request)
	}
}
