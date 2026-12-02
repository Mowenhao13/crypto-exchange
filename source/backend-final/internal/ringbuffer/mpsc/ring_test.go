package mpsc

import (
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
)

func TestQueueCapacityAndEmpty(t *testing.T) {
	queue := New[int](3)
	if queue.Capacity() != 4 {
		t.Fatalf("capacity = %d, want 4", queue.Capacity())
	}
	if _, status := queue.TryDequeue(); status != DequeueEmpty {
		t.Fatal("empty queue returned a value")
	}
}

func TestQueueCapacityOneFullAndWrap(t *testing.T) {
	queue := New[int](1)

	if !queue.TryEnqueue(1) {
		t.Fatal("capacity-one queue rejected first value")
	}
	if queue.TryEnqueue(2) {
		t.Fatal("full capacity-one queue accepted a value")
	}
	if got, status := queue.TryDequeue(); status != DequeueReady || got != 1 {
		t.Fatalf("dequeue = (%d, %v), want (1, ready)", got, status)
	}
	if !queue.TryEnqueue(2) {
		t.Fatal("capacity-one queue rejected value after wrap")
	}
	if got, status := queue.TryDequeue(); status != DequeueReady || got != 2 {
		t.Fatalf("dequeue after wrap = (%d, %v), want (2, ready)", got, status)
	}
}

func TestQueueRejectsRoundedCapacityAbovePlatformLimit(t *testing.T) {
	platformLimit := uint64(int(^uint(0) >> 1))
	defer func() {
		if recover() == nil {
			t.Fatal("queue accepted capacity above platform limit")
		}
	}()
	New[byte](platformLimit)
}

func TestQueueFIFOAcrossWrap(t *testing.T) {
	queue := New[int](4)

	for value := 1; value <= 4; value++ {
		if !queue.TryEnqueue(value) {
			t.Fatalf("enqueue %d failed", value)
		}
	}
	if queue.TryEnqueue(5) {
		t.Fatal("full queue accepted a value")
	}
	for want := 1; want <= 4; want++ {
		got, status := queue.TryDequeue()
		if status != DequeueReady || got != want {
			t.Fatalf("dequeue = (%d, %v), want (%d, ready)", got, status, want)
		}
	}
	for value := 5; value <= 8; value++ {
		if !queue.TryEnqueue(value) {
			t.Fatalf("enqueue %d failed after wrap", value)
		}
	}
	for want := 5; want <= 8; want++ {
		got, status := queue.TryDequeue()
		if status != DequeueReady || got != want {
			t.Fatalf("dequeue after wrap = (%d, %v), want (%d, ready)", got, status, want)
		}
	}
}

func TestQueueDoesNotSkipReservedSlot(t *testing.T) {
	queue := New[int](4)
	if !atomic.CompareAndSwapUint64(&queue.enqueue.value, 0, 1) {
		t.Fatal("failed to reserve first slot")
	}
	if !queue.TryEnqueue(2) {
		t.Fatal("failed to enqueue behind reserved slot")
	}
	if _, status := queue.TryDequeue(); status != DequeuePending {
		t.Fatal("consumer skipped a reserved slot")
	}

	queue.cell[0].value = 1
	atomic.StoreUint64(&queue.cell[0].sequence, 1)
	if got, status := queue.TryDequeue(); status != DequeueReady || got != 1 {
		t.Fatalf("first dequeue = (%d, %v), want (1, ready)", got, status)
	}
	if got, status := queue.TryDequeue(); status != DequeueReady || got != 2 {
		t.Fatalf("second dequeue = (%d, %v), want (2, ready)", got, status)
	}
}

func TestQueueReleasesPointerValuesOnPop(t *testing.T) {
	queue := New[*int](1)
	value := 7
	if !queue.TryEnqueue(&value) {
		t.Fatal("enqueue failed")
	}
	got, status := queue.TryDequeue()
	if status != DequeueReady || got != &value {
		t.Fatalf("dequeue = (%p, %v), want (%p, ready)", got, status, &value)
	}
	if queue.cell[0].value != nil {
		t.Fatal("popped pointer remains referenced by queue")
	}
}

func TestQueueOperationsDoNotAllocate(t *testing.T) {
	queue := New[uint64](1)
	allocs := testing.AllocsPerRun(1_000, func() {
		if !queue.TryEnqueue(1) {
			panic("enqueue failed")
		}
		if _, status := queue.TryDequeue(); status != DequeueReady {
			panic("dequeue failed")
		}
	})
	if allocs != 0 {
		t.Fatalf("enqueue/dequeue allocations = %f, want 0", allocs)
	}
}

func TestQueueWaitWakesOnEnqueue(t *testing.T) {
	queue := New[int](1)
	woke := make(chan bool, 1)
	started := make(chan struct{})
	go func() {
		close(started)
		woke <- queue.Wait(nil)
	}()
	<-started
	for atomic.LoadUint32(&queue.waiting.value) == 0 {
		runtime.Gosched()
	}

	if !queue.TryEnqueue(1) {
		t.Fatal("enqueue failed")
	}
	select {
	case notified := <-woke:
		if !notified {
			t.Fatal("Wait reported timeout without a timeout channel")
		}
	case <-time.After(time.Second):
		t.Fatal("Wait did not wake after enqueue")
	}
}

func TestQueueWaitReturnsImmediatelyWhenDataIsAvailable(t *testing.T) {
	queue := New[int](1)
	if !queue.TryEnqueue(1) {
		t.Fatal("enqueue failed")
	}
	if !queue.Wait(time.After(time.Second)) {
		t.Fatal("Wait timed out while data was available")
	}
}

func TestQueueSmallMPSC(t *testing.T) {
	const (
		producers   = 2
		perProducer = 10
	)
	queue := New[uint64](4)
	var wait sync.WaitGroup
	wait.Add(producers)
	for producer := 0; producer < producers; producer++ {
		producer := producer
		go func() {
			defer wait.Done()
			for value := uint64(1); value <= perProducer; value++ {
				item := uint64(producer+1)<<32 | value
				for !queue.TryEnqueue(item) {
					runtime.Gosched()
				}
			}
		}()
	}
	var got []uint64
	for len(got) < producers*perProducer {
		item, status := queue.TryDequeue()
		if status != DequeueReady {
			runtime.Gosched()
			continue
		}
		got = append(got, item)
	}
	wait.Wait()
	if len(got) != producers*perProducer {
		t.Fatalf("consumed %d values, want %d", len(got), producers*perProducer)
	}
}

func TestQueueConcurrentProducerConsumer(t *testing.T) {
	const (
		producers   = 8
		perProducer = 20_000
	)

	queue := New[uint64](128)
	var consumerErr atomic.Value
	var enqueuedCount uint64
	last := make([]uint64, producers)
	done := make(chan struct{})
	stopProducers := make(chan struct{})

	var producersDone sync.WaitGroup
	producersDone.Add(producers)
	for producer := 0; producer < producers; producer++ {
		producer := producer
		go func() {
			defer producersDone.Done()
			for value := uint64(1); value <= perProducer; value++ {
				item := uint64(producer+1)<<32 | value
				for !queue.TryEnqueue(item) {
					select {
					case <-stopProducers:
						return
					default:
						runtime.Gosched()
					}
				}
				atomic.AddUint64(&enqueuedCount, 1)
			}
		}()
	}

	go func() {
		defer close(done)
		for consumed := 0; consumed < producers*perProducer; {
			item, status := queue.TryDequeue()
			if status != DequeueReady {
				runtime.Gosched()
				continue
			}
			producer := int(item>>32) - 1
			value := item & 0xffffffff
			if value != last[producer]+1 {
				consumerErr.Store(item)
				close(stopProducers)
				return
			}
			last[producer] = value
			consumed++
		}
	}()

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("producer/consumer stress timed out")
	}
	if value := consumerErr.Load(); value != nil {
		t.Fatalf("consumer observed out-of-order value: %v", value)
	}
	producersDone.Wait()
	if got := atomic.LoadUint64(&enqueuedCount); got != producers*perProducer {
		t.Fatalf("enqueued count = %d, want %d", got, producers*perProducer)
	}
	if queue.Len() != 0 {
		t.Fatalf("queue length = %d, want 0", queue.Len())
	}
}

func TestQueueDoesNotRejectWhenCapacityRemains(t *testing.T) {
	const (
		trials    = 100
		producers = 32
	)

	for trial := 0; trial < trials; trial++ {
		queue := New[uint64](producers * 2)
		var rejected uint64
		var wait sync.WaitGroup
		wait.Add(producers)
		for producer := 0; producer < producers; producer++ {
			producer := producer
			go func() {
				defer wait.Done()
				if !queue.TryEnqueue(uint64(producer + 1)) {
					atomic.AddUint64(&rejected, 1)
				}
			}()
		}
		wait.Wait()

		if got := atomic.LoadUint64(&rejected); got != 0 {
			t.Fatalf("trial %d: rejected %d enqueues while capacity remained", trial, got)
		}
		for consumed := 0; consumed < producers; consumed++ {
			if _, status := queue.TryDequeue(); status != DequeueReady {
				t.Fatalf("trial %d: dequeue status = %s", trial, status)
			}
		}
	}
}

type queueHistoryInput struct {
	enqueue bool
	value   int
}

type queueHistoryOutput struct {
	ok    bool
	value int
}

type queueHistoryState struct {
	values []int
}

func TestQueueConcurrentHistoryIsLinearizable(t *testing.T) {
	const (
		producers   = 2
		perProducer = 32
		capacity    = 8
	)

	queue := New[int](capacity)
	history := make([]porcupine.Operation, 0, producers*perProducer*2)
	var historyMu sync.Mutex
	historyStart := time.Now()
	now := func() int64 {
		return time.Since(historyStart).Nanoseconds()
	}
	var producersDone sync.WaitGroup
	producersDone.Add(producers)
	for producer := 0; producer < producers; producer++ {
		producer := producer
		go func() {
			defer producersDone.Done()
			for value := 0; value < perProducer; value++ {
				item := producer*perProducer + value + 1
				for {
					call := now()
					ok := queue.TryEnqueue(item)
					ret := now()
					historyMu.Lock()
					history = append(history, porcupine.Operation{
						ClientId: producer + 1,
						Input:    queueHistoryInput{enqueue: true, value: item},
						Call:     call,
						Output:   queueHistoryOutput{ok: ok},
						Return:   ret,
					})
					historyMu.Unlock()
					if ok {
						break
					}
					runtime.Gosched()
				}
			}
		}()
	}

	consumerDone := make(chan struct{})
	go func() {
		defer close(consumerDone)
		for consumed := 0; consumed < producers*perProducer; {
			call := now()
			value, status := queue.TryDequeue()
			for status == DequeuePending {
				runtime.Gosched()
				call = now()
				value, status = queue.TryDequeue()
			}
			historyMu.Lock()
			history = append(history, porcupine.Operation{
				ClientId: producers + 1,
				Input:    queueHistoryInput{},
				Call:     call,
				Output:   queueHistoryOutput{ok: status == DequeueReady, value: value},
				Return:   now(),
			})
			historyMu.Unlock()
			if status == DequeueReady {
				consumed++
			} else {
				runtime.Gosched()
			}
		}
	}()

	producersDone.Wait()
	<-consumerDone

	model := porcupine.Model{
		Init: func() interface{} {
			return queueHistoryState{}
		},
		Step: func(state interface{}, input interface{}, output interface{}) (bool, interface{}) {
			current := state.(queueHistoryState)
			op := input.(queueHistoryInput)
			result := output.(queueHistoryOutput)

			if op.enqueue {
				if !result.ok {
					return len(current.values) == capacity, current
				}
				if len(current.values) == capacity {
					return false, state
				}
				next := append([]int(nil), current.values...)
				next = append(next, op.value)
				return true, queueHistoryState{values: next}
			}

			if !result.ok {
				return len(current.values) == 0, current
			}
			if len(current.values) == 0 || current.values[0] != result.value {
				return false, state
			}
			next := append([]int(nil), current.values[1:]...)
			return true, queueHistoryState{values: next}
		},
		Equal: func(left interface{}, right interface{}) bool {
			a := left.(queueHistoryState).values
			b := right.(queueHistoryState).values
			if len(a) != len(b) {
				return false
			}
			for i := range a {
				if a[i] != b[i] {
					return false
				}
			}
			return true
		},
	}
	if result := porcupine.CheckOperationsTimeout(model, history, 5*time.Second); result != porcupine.Ok {
		t.Logf("history: %+v", history)
		t.Fatalf("queue history is not linearizable: %s", result)
	}
}

func BenchmarkTryEnqueueTryDequeue(b *testing.B) {
	queue := New[uint64](64)
	value := uint64(1)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if !queue.TryEnqueue(value) {
			b.Fatal("enqueue failed")
		}
		got, status := queue.TryDequeue()
		if status != DequeueReady || got != value {
			b.Fatalf("dequeue = (%d, %v), want (%d, ready)", got, status, value)
		}
		value++
	}
}

func BenchmarkQueueMultiProducer(b *testing.B) {
	for _, producers := range []int{1, 2, 4, 8, 16} {
		producers := producers
		b.Run(fmt.Sprintf("producers-%d", producers), func(b *testing.B) {
			queue := New[uint64](1_024)
			perProducer := (b.N + producers - 1) / producers
			total := perProducer * producers

			var producerWait sync.WaitGroup
			producerWait.Add(producers)
			var consumerWait sync.WaitGroup
			consumerWait.Add(1)

			b.ReportAllocs()
			b.ResetTimer()
			for producer := 0; producer < producers; producer++ {
				producer := producer
				go func() {
					defer producerWait.Done()
					base := uint64(producer) << 32
					for value := uint64(1); value <= uint64(perProducer); value++ {
						for !queue.TryEnqueue(base | value) {
							runtime.Gosched()
						}
					}
				}()
			}
			go func() {
				defer consumerWait.Done()
				consumed := 0
				for consumed < total {
					if _, status := queue.TryDequeue(); status == DequeueReady {
						consumed++
						continue
					}
					runtime.Gosched()
				}
			}()

			producerWait.Wait()
			consumerWait.Wait()
			b.StopTimer()
		})
	}
}
