package main

import (
	"flag"
	"fmt"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/replay/partition"
)

func main() {
	var (
		source         string
		output         string
		quote          string
		cpusRaw        string
		partitionCount int
	)
	flag.StringVar(&source, "source", "", "Nasdaq TotalView-ITCH gzip or plain source")
	flag.StringVar(&output, "output", "", "partition plan JSON output")
	flag.StringVar(&quote, "quote", "USDT", "quote asset for generated markets")
	flag.StringVar(&cpusRaw, "cpus", "", "comma-separated CPU IDs; empty uses the process CPU affinity set")
	flag.IntVar(&partitionCount, "partitions", 0, "partition count; 0 uses the allowed CPU count")
	flag.Parse()
	if source == "" || output == "" {
		fmt.Fprintln(os.Stderr, "-source and -output are required")
		os.Exit(64)
	}

	cpus, err := partition.AllowedCPUs()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if strings.TrimSpace(cpusRaw) != "" {
		cpus, err = parseCPUs(cpusRaw)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(64)
		}
	}
	if partitionCount <= 0 {
		partitionCount = min(runtime.GOMAXPROCS(0), len(cpus))
	}
	if partitionCount > len(cpus) {
		if partitionCount%len(cpus) != 0 {
			fmt.Fprintf(
				os.Stderr,
				"partitions=%d must be a multiple of available CPUs=%d for lane oversubscription\n",
				partitionCount,
				len(cpus),
			)
			os.Exit(64)
		}
		baseCPUs := append([]int(nil), cpus...)
		cpus = make([]int, partitionCount)
		for i := range cpus {
			cpus[i] = baseCPUs[i%len(baseCPUs)]
		}
	}

	weights, err := partition.Scan(source, quote)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	plan, err := partition.Build(
		source,
		weights,
		partitionCount,
		cpus,
		time.Now(),
	)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if err := partition.Write(output, plan); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Fprintf(
		os.Stderr,
		"wrote %d partitions for %d stocks to %s\n",
		plan.PartitionCount,
		len(weights),
		output,
	)
	for _, spec := range plan.Partitions {
		fmt.Fprintf(
			os.Stderr,
			"partition=%d cpu=%d stocks=%d weight=%d total_messages=%d\n",
			spec.ID,
			spec.CPU,
			len(spec.Stocks),
			spec.Weight,
			spec.TotalMessages,
		)
	}
}

func parseCPUs(raw string) ([]int, error) {
	seen := make(map[int]struct{})
	cpus := make([]int, 0)
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		if strings.Contains(part, "-") {
			bounds := strings.SplitN(part, "-", 2)
			start, err := strconv.Atoi(strings.TrimSpace(bounds[0]))
			if err != nil || start < 0 {
				return nil, fmt.Errorf("invalid CPU range %q", part)
			}
			end, err := strconv.Atoi(strings.TrimSpace(bounds[1]))
			if err != nil || end < start {
				return nil, fmt.Errorf("invalid CPU range %q", part)
			}
			for cpu := start; cpu <= end; cpu++ {
				if _, ok := seen[cpu]; !ok {
					seen[cpu] = struct{}{}
					cpus = append(cpus, cpu)
				}
			}
			continue
		}
		cpu, err := strconv.Atoi(part)
		if err != nil || cpu < 0 {
			return nil, fmt.Errorf("invalid CPU %q", part)
		}
		if _, ok := seen[cpu]; !ok {
			seen[cpu] = struct{}{}
			cpus = append(cpus, cpu)
		}
	}
	sort.Ints(cpus)
	if len(cpus) == 0 {
		return nil, fmt.Errorf("CPU list is empty")
	}
	return cpus, nil
}
