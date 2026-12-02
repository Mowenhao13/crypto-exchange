package spsc

import (
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
)

func TestRingCapacityAndEmpty(t *testing.T) {
	ring := New[int](3)
	if ring.Capacity() != 4 {
		t.Fatalf("capacity = %d, want 4", ring.Capacity())
	}
	if _, ok := ring.TryPop(); ok {
		t.Fatal("empty ring returned a value")
	}
}

func TestRingFIFOAcrossWrap(t *testing.T) {
	ring := New[int](4)

	for value := 1; value <= 4; value++ {
		if !ring.TryPush(value) {
			t.Fatalf("push %d failed", value)
		}
	}
	if ring.TryPush(5) {
		t.Fatal("full ring accepted a value")
	}
	for want := 1; want <= 4; want++ {
		got, ok := ring.TryPop()
		if !ok || got != want {
			t.Fatalf("pop = (%d, %v), want (%d, true)", got, ok, want)
		}
	}
	for value := 5; value <= 8; value++ {
		if !ring.TryPush(value) {
			t.Fatalf("push %d failed after wrap", value)
		}
	}
	for want := 5; want <= 8; want++ {
		got, ok := ring.TryPop()
		if !ok || got != want {
			t.Fatalf("pop after wrap = (%d, %v), want (%d, true)", got, ok, want)
		}
	}
}

func TestRingReleasesPointerValuesOnPop(t *testing.T) {
	ring := New[*int](1)
	value := 7
	if !ring.TryPush(&value) {
		t.Fatal("push failed")
	}
	got, ok := ring.TryPop()
	if !ok || got != &value {
		t.Fatalf("pop = (%p, %v), want (%p, true)", got, ok, &value)
	}
	if ring.cell[0].value != nil {
		t.Fatal("popped pointer remains referenced by ring")
	}
}

func TestRingOperationsDoNotAllocate(t *testing.T) {
	ring := New[uint64](1)
	allocs := testing.AllocsPerRun(1_000, func() {
		if !ring.TryPush(1) {
			panic("push failed")
		}
		if _, ok := ring.TryPop(); !ok {
			panic("pop failed")
		}
	})
	if allocs != 0 {
		t.Fatalf("push/pop allocations = %f, want 0", allocs)
	}
}

func TestRingConcurrentProducerConsumer(t *testing.T) {
	const messages = 200_000

	ring := New[uint64](64)
	done := make(chan struct{})
	var consumerErr atomic.Value

	var wait sync.WaitGroup
	wait.Add(2)
	go func() {
		defer wait.Done()
		value := uint64(1)
		for value <= messages {
			if ring.TryPush(value) {
				value++
				continue
			}
			runtime.Gosched()
		}
	}()
	go func() {
		defer wait.Done()
		var want uint64 = 1
		for want <= messages {
			got, ok := ring.TryPop()
			if !ok {
				runtime.Gosched()
				continue
			}
			if got != want {
				consumerErr.Store(got)
				close(done)
				return
			}
			want++
		}
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("producer/consumer stress timed out")
	}
	wait.Wait()

	if value := consumerErr.Load(); value != nil {
		t.Fatalf("consumer observed out-of-order value: %v", value)
	}
	if ring.Len() != 0 {
		t.Fatalf("ring length = %d, want 0", ring.Len())
	}
}

type ringHistoryInput struct {
	kind  string
	value int
}

type ringHistoryOutput struct {
	value int
	ok    bool
}

type ringHistoryState struct {
	values [4]int
	count  int
}

func TestRingConcurrentHistoryIsLinearizable(t *testing.T) {
	const (
		capacity     = 4
		pushCount    = 200
		producerID   = 1
		consumerID   = 2
		checkTimeout = 5 * time.Second
	)

	ring := New[int](capacity)
	history := make([]porcupine.Operation, 0, pushCount*2)
	var historyMu sync.Mutex

	var wait sync.WaitGroup
	wait.Add(2)
	go func() {
		defer wait.Done()
		for value := 1; value <= pushCount; value++ {
			call := time.Now().UnixNano()
			for !ring.TryPush(value) {
				runtime.Gosched()
			}
			ret := time.Now().UnixNano()
			historyMu.Lock()
			history = append(history, porcupine.Operation{
				ClientId: producerID,
				Input:    ringHistoryInput{kind: "push", value: value},
				Call:     call,
				Output:   ringHistoryOutput{ok: true},
				Return:   ret,
			})
			historyMu.Unlock()
		}
	}()
	go func() {
		defer wait.Done()
		popped := 0
		for popped < pushCount {
			call := time.Now().UnixNano()
			value, ok := ring.TryPop()
			ret := time.Now().UnixNano()
			historyMu.Lock()
			history = append(history, porcupine.Operation{
				ClientId: consumerID,
				Input:    ringHistoryInput{kind: "pop"},
				Call:     call,
				Output:   ringHistoryOutput{value: value, ok: ok},
				Return:   ret,
			})
			historyMu.Unlock()
			if ok {
				popped++
			} else {
				runtime.Gosched()
			}
		}
	}()
	wait.Wait()

	model := porcupine.Model{
		Init: func() interface{} {
			return ringHistoryState{}
		},
		Step: func(state interface{}, input interface{}, output interface{}) (bool, interface{}) {
			current := state.(ringHistoryState)
			op := input.(ringHistoryInput)
			result := output.(ringHistoryOutput)

			switch op.kind {
			case "push":
				if !result.ok || current.count == capacity {
					return false, state
				}
				current.values[current.count] = op.value
				current.count++
				return true, current
			case "pop":
				if !result.ok {
					return current.count == 0, current
				}
				if current.count == 0 || result.value != current.values[0] {
					return false, state
				}
				copy(current.values[:], current.values[1:current.count])
				current.count--
				current.values[current.count] = 0
				return true, current
			default:
				return false, state
			}
		},
		Equal: func(left interface{}, right interface{}) bool {
			return left.(ringHistoryState) == right.(ringHistoryState)
		},
	}
	if result := porcupine.CheckOperationsTimeout(model, history, checkTimeout); result != porcupine.Ok {
		t.Fatalf("ring history is not linearizable: %s", result)
	}
}

func BenchmarkTryPushTryPop(b *testing.B) {
	ring := New[uint64](64)
	value := uint64(1)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if !ring.TryPush(value) {
			b.Fatal("push failed")
		}
		if got, ok := ring.TryPop(); !ok || got != value {
			b.Fatalf("pop = (%d, %v), want (%d, true)", got, ok, value)
		}
		value++
	}
}
