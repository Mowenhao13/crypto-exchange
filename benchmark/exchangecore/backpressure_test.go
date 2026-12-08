package exchangecore

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"testing"
	"time"

	sourceengine "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/ringbuffer/mpsc"
)

func TestEnqueueTaskBackpressuresUntilSpaceAvailable(t *testing.T) {
	engine := &Engine{}
	worker := newBackpressureTestWorker(1)
	if !worker.taskRing.TryEnqueue(taskRequest{}) {
		t.Fatal("failed to fill task ring")
	}

	result := make(chan error, 1)
	go func() {
		result <- engine.enqueueTask(context.Background(), worker, taskRequest{})
	}()

	waitForProducerWaiters(t, worker, 1)
	select {
	case err := <-result:
		t.Fatalf("enqueue returned before space was available: %v", err)
	default:
	}

	if _, status := worker.taskRing.TryDequeue(); status != mpsc.DequeueReady {
		t.Fatalf("dequeue status=%s, want READY", status)
	}
	worker.signalProducerSpace()

	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("enqueue failed after wake: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("enqueue did not resume after space became available")
	}
	if got := worker.producerWaiters.Load(); got != 0 {
		t.Fatalf("producer waiters=%d, want 0", got)
	}
	if got := worker.taskRing.Len(); got != 1 {
		t.Fatalf("task ring length=%d, want 1", got)
	}
}

func TestEnqueueTaskBackpressureSupportsMultipleProducers(t *testing.T) {
	const producers = 8

	engine := &Engine{}
	worker := newBackpressureTestWorker(1)
	if !worker.taskRing.TryEnqueue(taskRequest{}) {
		t.Fatal("failed to fill task ring")
	}

	results := make(chan error, producers)
	for range producers {
		go func() {
			results <- engine.enqueueTask(context.Background(), worker, taskRequest{})
		}()
	}

	waitForProducerWaiters(t, worker, producers)
	for range producers {
		if _, status := worker.taskRing.TryDequeue(); status != mpsc.DequeueReady {
			t.Fatalf("dequeue status=%s, want READY", status)
		}
		worker.signalProducerSpace()
		select {
		case err := <-results:
			if err != nil {
				t.Fatalf("enqueue failed: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("a waiting producer was not woken")
		}
	}
	if got := worker.producerWaiters.Load(); got != 0 {
		t.Fatalf("producer waiters=%d, want 0", got)
	}
}

func TestEnqueueTaskBackpressureHonorsCancellation(t *testing.T) {
	engine := &Engine{}
	worker := newBackpressureTestWorker(1)
	if !worker.taskRing.TryEnqueue(taskRequest{}) {
		t.Fatal("failed to fill task ring")
	}

	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		result <- engine.enqueueTask(ctx, worker, taskRequest{})
	}()

	waitForProducerWaiters(t, worker, 1)
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("enqueue error=%v, want context canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("enqueue did not stop after context cancellation")
	}
	if got := worker.producerWaiters.Load(); got != 0 {
		t.Fatalf("producer waiters=%d, want 0", got)
	}
}

func TestEnqueueTaskBackpressureStopsOnWorkerClose(t *testing.T) {
	engine := &Engine{}
	worker := newBackpressureTestWorker(1)
	if !worker.taskRing.TryEnqueue(taskRequest{}) {
		t.Fatal("failed to fill task ring")
	}

	result := make(chan error, 1)
	go func() {
		result <- engine.enqueueTask(context.Background(), worker, taskRequest{})
	}()

	waitForProducerWaiters(t, worker, 1)
	worker.closed.Store(true)
	close(worker.done)
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("enqueue succeeded after worker close")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("enqueue did not stop after worker close")
	}
	if got := worker.producerWaiters.Load(); got != 0 {
		t.Fatalf("producer waiters=%d, want 0", got)
	}
}

func TestEngineBackpressureWithSingleSlotRing(t *testing.T) {
	const orderCount = 64

	eng, err := NewEngine(DataPlan{Symbols: 1}, EngineOptions{
		MatchingEngines:           1,
		RingBufferSize:            1,
		OrderPoolCapacityBySymbol: []int{orderCount + 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	results := make(chan error, orderCount)
	var wait sync.WaitGroup
	wait.Add(orderCount)
	for i := 0; i < orderCount; i++ {
		i := i
		go func() {
			defer wait.Done()
			results <- eng.SubmitSync(context.Background(), Command{
				Seq:       uint64(i + 1),
				OrderID:   sourceengine.OrderID(i + 1),
				UserID:    int64(i + 1),
				Symbol:    0,
				Kind:      CommandPlace,
				OrderType: BenchmarkGTC,
				Bid:       true,
				Price:     sourceengine.PriceTicks(1_000 + i),
				Size:      1,
				Timestamp: time.Now().UnixNano(),
			})
		}()
	}

	finished := make(chan struct{})
	go func() {
		wait.Wait()
		close(finished)
	}()
	select {
	case <-finished:
	case <-time.After(5 * time.Second):
		t.Fatal("engine did not drain concurrent producers through a single-slot ring")
	}
	close(results)
	for err := range results {
		if err != nil {
			t.Fatalf("SubmitSync failed: %v", err)
		}
	}
}

func newBackpressureTestWorker(capacity int) *engineWorker {
	return &engineWorker{
		taskRing:       mpsc.New[taskRequest](uint64(capacity)),
		done:           make(chan struct{}),
		spaceAvailable: make(chan struct{}, 1),
		enqueueSpins:   32,
	}
}

func waitForProducerWaiters(t *testing.T, worker *engineWorker, want uint32) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for worker.producerWaiters.Load() != want {
		if time.Now().After(deadline) {
			t.Fatalf(
				"producer waiters=%d, want %d",
				worker.producerWaiters.Load(),
				want,
			)
		}
		runtime.Gosched()
	}
}
