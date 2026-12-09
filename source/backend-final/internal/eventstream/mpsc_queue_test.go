package eventstream

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestMPSCQueueCarriesValuesFromMultipleProducers(t *testing.T) {
	queue := NewMPSC[int](8)
	const producers = 4
	const perProducer = 100

	var wait sync.WaitGroup
	wait.Add(producers)
	for producer := 0; producer < producers; producer++ {
		go func(base int) {
			defer wait.Done()
			for i := 0; i < perProducer; i++ {
				if !queue.PublishContext(context.Background(), base+i) {
					return
				}
			}
		}(producer * perProducer)
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	seen := make(map[int]struct{}, producers*perProducer)
	for len(seen) < producers*perProducer {
		value, ok := queue.Next(ctx)
		if !ok {
			t.Fatal("consumer timed out")
		}
		seen[value] = struct{}{}
	}
	wait.Wait()
	if queue.Len() != 0 {
		t.Fatalf("queue length=%d want=0", queue.Len())
	}
}

func TestMPSCQueueHonorsCanceledContext(t *testing.T) {
	queue := NewMPSC[int](1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, ok := queue.Next(ctx); ok {
		t.Fatal("canceled consumer received a value")
	}
}
