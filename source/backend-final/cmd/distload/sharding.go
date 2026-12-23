package main

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
)

// MarketSpec describes a trading symbol and its relative traffic weight.
type MarketSpec struct {
	Symbol string
	Weight float64
}

// ParseMarkets parses a comma-separated list of "SYMBOL[:WEIGHT]".
// If weight is omitted, a Pareto-like weight 1/(rank^0.8) is assigned.
func ParseMarkets(raw string) ([]MarketSpec, error) {
	parts := strings.Split(raw, ",")
	out := make([]MarketSpec, 0, len(parts))
	for i, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		kv := strings.SplitN(part, ":", 2)
		sym := strings.TrimSpace(kv[0])
		if sym == "" {
			return nil, fmt.Errorf("empty symbol at index %d", i)
		}
		weight := 1.0 / math.Pow(float64(i+1), 0.8)
		if len(kv) == 2 {
			w, err := strconv.ParseFloat(strings.TrimSpace(kv[1]), 64)
			if err != nil || w <= 0 {
				return nil, fmt.Errorf("invalid weight for %s: %q", sym, kv[1])
			}
			weight = w
		}
		out = append(out, MarketSpec{Symbol: sym, Weight: weight})
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no valid markets provided")
	}
	return out, nil
}

// AssignMarketsLPT distributes markets across totalPods using Longest Processing Time
// first (greedy load balancing) so hot markets are spread evenly instead of colliding
// on the same pod.
func AssignMarketsLPT(markets []MarketSpec, podIndex, totalPods int) ([]MarketSpec, error) {
	if totalPods <= 0 {
		return nil, fmt.Errorf("totalPods must be positive, got %d", totalPods)
	}
	if podIndex < 0 || podIndex >= totalPods {
		return nil, fmt.Errorf("podIndex %d out of range [0, %d)", podIndex, totalPods)
	}

	sorted := make([]MarketSpec, len(markets))
	copy(sorted, markets)
	sort.SliceStable(sorted, func(i, j int) bool {
		if sorted[i].Weight == sorted[j].Weight {
			return sorted[i].Symbol < sorted[j].Symbol
		}
		return sorted[i].Weight > sorted[j].Weight
	})

	loads := make([]float64, totalPods)
	buckets := make([][]MarketSpec, totalPods)

	for _, m := range sorted {
		minPod := 0
		for p := 1; p < totalPods; p++ {
			if loads[p] < loads[minPod] {
				minPod = p
			}
		}
		loads[minPod] += m.Weight
		buckets[minPod] = append(buckets[minPod], m)
	}

	return buckets[podIndex], nil
}
