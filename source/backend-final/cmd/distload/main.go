package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/matchingrpc"
)

type metricsState struct {
	sent atomic.Int64
	ok   atomic.Int64
	err  atomic.Int64
}

var globalMetrics metricsState

func envInt(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if parsed, err := strconv.Atoi(v); err == nil {
			return parsed
		}
	}
	return fallback
}

func main() {
	var (
		addr        = flag.String("addr", "matching-s0-0.matching-hs.crypto-exchange.svc.cluster.local:41001", "matchingrpc target address")
		shardID     = flag.String("shard", "shard-0", "target shard ID")
		marketsRaw  = flag.String("markets", "BTC-USDT:100,ETH-USDT:80,SOL-USDT:50,DOGE-USDT:20", "comma-separated SYMBOL[:WEIGHT] list")
		rate        = flag.Int("rate", 1000, "open-model target requests per second per pod")
		workers     = flag.Int("workers", 16, "concurrent matchingrpc client connections per pod")
		duration    = flag.Duration("duration", 2*time.Minute, "load test duration")
		podIndex    = flag.Int("pod-index", envInt("JOB_COMPLETION_INDEX", 0), "indexed job pod index")
		totalPods   = flag.Int("total-pods", envInt("JOB_COMPLETION_TOTAL", 1), "total indexed job pods")
		metricsAddr = flag.String("metrics-addr", ":39192", "prometheus metrics listen address")
	)
	flag.Parse()

	allMarkets, err := ParseMarkets(*marketsRaw)
	if err != nil {
		log.Fatalf("invalid -markets: %v", err)
	}
	assigned, err := AssignMarketsLPT(allMarkets, *podIndex, *totalPods)
	if err != nil {
		log.Fatalf("AssignMarketsLPT failed: %v", err)
	}
	if len(assigned) == 0 {
		log.Printf("pod %d/%d has no assigned markets, exiting cleanly", *podIndex, *totalPods)
		return
	}

	log.Printf("distload starting pod=%d/%d addr=%s shard=%s rate=%d/s workers=%d assigned_markets=%v",
		*podIndex, *totalPods, *addr, *shardID, *rate, *workers, assigned)

	podLabel := strconv.Itoa(*podIndex)
	go func() {
		mux := http.NewServeMux()
		mux.HandleFunc("/metrics", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/plain; version=0.0.4")
			fmt.Fprintf(w, "distload_requests_total{pod=%q,status=\"sent\"} %d\n", podLabel, globalMetrics.sent.Load())
			fmt.Fprintf(w, "distload_requests_total{pod=%q,status=\"ok\"} %d\n", podLabel, globalMetrics.ok.Load())
			fmt.Fprintf(w, "distload_requests_total{pod=%q,status=\"err\"} %d\n", podLabel, globalMetrics.err.Load())
		})
		if err := http.ListenAndServe(*metricsAddr, mux); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("metrics server error: %v", err)
		}
	}()

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	ctx, durCancel := context.WithTimeout(ctx, *duration)
	defer durCancel()

	// Build cumulative weight table for assigned markets.
	totalWeight := 0.0
	for _, m := range assigned {
		totalWeight += m.Weight
	}
	cumWeights := make([]float64, len(assigned))
	acc := 0.0
	for i, m := range assigned {
		acc += m.Weight / totalWeight
		cumWeights[i] = acc
	}

	jobs := make(chan int, *workers*4)
	var wg sync.WaitGroup

	var (
		totalSent atomic.Int64
		totalOK   atomic.Int64
		totalErr  atomic.Int64
		latMu     sync.Mutex
		latencies = make([]float64, 0, 65536)
	)

	userBase := int64(*podIndex+1) * 1_000_000

	for w := 0; w < *workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			client := matchingrpc.NewClient("tcp", *addr, 3*time.Second)
			defer client.Close()
			rng := rand.New(rand.NewSource(time.Now().UnixNano() + int64(workerID*997) + int64(*podIndex*31)))

			for seq := range jobs {
				r := rng.Float64()
				symIdx := sort.SearchFloat64s(cumWeights, r)
				if symIdx >= len(assigned) {
					symIdx = len(assigned) - 1
				}
				sym := assigned[symIdx].Symbol
				isBid := rng.Intn(2) == 0
				priceTicks := int64(50000 + rng.Intn(100) - 50)
				if !isBid && rng.Intn(5) == 0 {
					priceTicks = 49900 // taker cross
				} else if isBid && rng.Intn(5) == 0 {
					priceTicks = 50100 // taker cross
				}

				req := matchingrpc.Request{
					ShardID:       *shardID,
					Symbol:        sym,
					Type:          matchingrpc.CmdPlaceLimit,
					UserID:        userBase + int64(workerID),
					ClientOrderID: fmt.Sprintf("dl-%d-%d-%d", *podIndex, workerID, seq),
					Bid:           isBid,
					PriceTicks:    priceTicks,
					QtyLots:       1,
					SubmittedAt:   time.Now().UTC(),
				}

				start := time.Now()
				resp, err := client.Send(ctx, req)
				elapsedMs := float64(time.Since(start).Microseconds()) / 1000.0
				totalSent.Add(1)
				globalMetrics.sent.Add(1)

				if err != nil {
					totalErr.Add(1)
					globalMetrics.err.Add(1)
					continue
				}
				if resp.Status == matchingrpc.StatusOK {
					totalOK.Add(1)
					globalMetrics.ok.Add(1)
				} else {
					totalErr.Add(1)
					globalMetrics.err.Add(1)
				}

				latMu.Lock()
				if len(latencies) < 200000 {
					latencies = append(latencies, elapsedMs)
				}
				latMu.Unlock()
			}
		}(w)
	}

	// Open-model ticker pacing
	interval := time.Second / time.Duration(*rate)
	if interval < time.Microsecond {
		interval = time.Microsecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	seq := 0
loop:
	for {
		select {
		case <-ctx.Done():
			break loop
		case <-ticker.C:
			seq++
			select {
			case jobs <- seq:
			default:
				// Worker pool saturated; drop to preserve open-model arrival rate
			}
		}
	}
	close(jobs)
	wg.Wait()

	sort.Float64s(latencies)
	p := func(q float64) float64 {
		if len(latencies) == 0 {
			return 0
		}
		idx := int(float64(len(latencies)-1) * q)
		return latencies[idx]
	}
	log.Printf("distload finished pod=%d sent=%d ok=%d err=%d p50=%.3fms p95=%.3fms p99=%.3fms p99.9=%.3fms",
		*podIndex, totalSent.Load(), totalOK.Load(), totalErr.Load(),
		p(0.50), p(0.95), p(0.99), p(0.999))
}
