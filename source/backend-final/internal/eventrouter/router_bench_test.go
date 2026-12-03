package eventrouter

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/eventstream"
)

func BenchmarkRouterFanoutBySize(b *testing.B) {
	for _, size := range []int{1_000, 10_000, 100_000} {
		b.Run(fmt.Sprintf("%d_events", size), func(b *testing.B) {
			var (
				total             time.Duration
				marketDataLatency []time.Duration
				outboxLatency     []time.Duration
				privateLatency    []time.Duration
			)
			b.ReportAllocs()
			b.ResetTimer()

			for iteration := 0; iteration < b.N; iteration++ {
				upstream := eventstream.New[engine.Event](1_024)
				marketData := eventstream.New[engine.Event](1_024)
				outbox := eventstream.New[engine.Event](1_024)
				privateData := eventstream.New[engine.Event](1_024)
				router, err := New(
					"ETH",
					upstream,
					marketData,
					outbox,
					privateData,
					newTestOrderIDs(b),
					Options{},
				)
				if err != nil {
					b.Fatal(err)
				}

				ctx, cancel := context.WithCancel(context.Background())
				var routerWait sync.WaitGroup
				routerWait.Add(1)
				go func() {
					defer routerWait.Done()
					router.Run(ctx)
				}()

				starts := make([]time.Time, size)
				marketLatencies := make([]time.Duration, size)
				outboxLatencies := make([]time.Duration, size)
				privateLatencies := make([]time.Duration, size)
				var consumers sync.WaitGroup
				consumers.Add(3)
				go consumeLatencies(ctx, marketData, starts, marketLatencies, &consumers)
				go consumeLatencies(ctx, outbox, starts, outboxLatencies, &consumers)
				go consumeLatencies(ctx, privateData, starts, privateLatencies, &consumers)

				started := time.Now()
				for eventIndex := 0; eventIndex < size; eventIndex++ {
					starts[eventIndex] = time.Now()
					if !upstream.PublishContext(ctx, engine.Event{
						Market:   "ETH",
						Sequence: uint64(eventIndex + 1),
						Kind:     engine.EventKindOrderState,
					}) {
						b.Fatal("router benchmark canceled")
					}
				}
				consumers.Wait()
				total += time.Since(started)
				cancel()
				routerWait.Wait()
				marketDataLatency = append(marketDataLatency, marketLatencies...)
				outboxLatency = append(outboxLatency, outboxLatencies...)
				privateLatency = append(privateLatency, privateLatencies...)
			}

			if total > 0 {
				b.ReportMetric(float64(size*b.N)/total.Seconds(), "events/s")
			}
			b.ReportMetric(percentileMicros(marketDataLatency, 0.50), "md-p50-us")
			b.ReportMetric(percentileMicros(marketDataLatency, 0.99), "md-p99-us")
			b.ReportMetric(percentileMicros(outboxLatency, 0.50), "outbox-p50-us")
			b.ReportMetric(percentileMicros(outboxLatency, 0.99), "outbox-p99-us")
			b.ReportMetric(percentileMicros(privateLatency, 0.50), "private-p50-us")
			b.ReportMetric(percentileMicros(privateLatency, 0.99), "private-p99-us")
		})
	}
}

func consumeLatencies(
	ctx context.Context,
	queue *eventstream.Queue[engine.Event],
	starts []time.Time,
	latencies []time.Duration,
	wait *sync.WaitGroup,
) {
	defer wait.Done()
	for index := range latencies {
		event, ok := queue.Next(ctx)
		if !ok {
			return
		}
		latencies[index] = time.Since(starts[event.Sequence-1])
	}
}

func percentileMicros(values []time.Duration, percentile float64) float64 {
	if len(values) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), values...)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i] < sorted[j]
	})
	index := int(float64(len(sorted)-1) * percentile)
	return float64(sorted[index].Nanoseconds()) / 1_000
}
