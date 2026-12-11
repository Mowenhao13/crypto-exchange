package partition

import (
	"testing"
	"time"
)

func TestBuildSpreadsHotSymbolsBeforeColdSymbols(t *testing.T) {
	weights := []StockWeight{
		{StockLocate: 1, Stock: "SPY", Market: "SPY-USDT", PeakMessages1s: 1_000, TotalMessages: 10_000},
		{StockLocate: 2, Stock: "QQQ", Market: "QQQ-USDT", PeakMessages1s: 900, TotalMessages: 9_000},
		{StockLocate: 3, Stock: "NVDA", Market: "NVDA-USDT", PeakMessages1s: 800, TotalMessages: 8_000},
		{StockLocate: 4, Stock: "COLD1", Market: "COLD1-USDT", PeakMessages1s: 1, TotalMessages: 1},
		{StockLocate: 5, Stock: "COLD2", Market: "COLD2-USDT", PeakMessages1s: 1, TotalMessages: 1},
		{StockLocate: 6, Stock: "COLD3", Market: "COLD3-USDT", PeakMessages1s: 1, TotalMessages: 1},
	}
	plan, err := Build("source.itch", weights, 3, []int{0, 2, 4}, time.Unix(1, 0))
	if err != nil {
		t.Fatal(err)
	}
	hotPartitions := make(map[int]struct{})
	for _, spec := range plan.Partitions {
		for _, stock := range spec.Stocks {
			if stock.Hot {
				hotPartitions[spec.ID] = struct{}{}
			}
		}
	}
	if len(hotPartitions) != 3 {
		t.Fatalf("hot partitions=%v", hotPartitions)
	}
	routes := plan.PartitionByStock()
	if len(routes) != len(weights) {
		t.Fatalf("routes=%d want=%d", len(routes), len(weights))
	}
	totalStocks := 0
	for _, spec := range plan.Partitions {
		totalStocks += len(spec.Stocks)
		hot := 0
		for _, stock := range spec.Stocks {
			if stock.Hot {
				hot++
			}
		}
		if hot != 1 {
			t.Fatalf("partition %d hot stocks=%d want=1", spec.ID, hot)
		}
	}
	if totalStocks != len(weights) {
		t.Fatalf("stocks=%d want=%d", totalStocks, len(weights))
	}
}

func TestBuildBalancesColdSymbolsWithLPT(t *testing.T) {
	weights := []StockWeight{
		{StockLocate: 1, Stock: "HOT1", Market: "HOT1-USDT", PeakMessages1s: 100, TotalMessages: 1_000},
		{StockLocate: 2, Stock: "HOT2", Market: "HOT2-USDT", PeakMessages1s: 80, TotalMessages: 800},
		{StockLocate: 3, Stock: "HOT3", Market: "HOT3-USDT", PeakMessages1s: 60, TotalMessages: 600},
		{StockLocate: 4, Stock: "COLD1", Market: "COLD1-USDT", PeakMessages1s: 39, TotalMessages: 390},
		{StockLocate: 5, Stock: "COLD2", Market: "COLD2-USDT", PeakMessages1s: 38, TotalMessages: 380},
		{StockLocate: 6, Stock: "COLD3", Market: "COLD3-USDT", PeakMessages1s: 37, TotalMessages: 370},
	}
	plan, err := Build("source.itch", weights, 3, []int{0, 1, 2}, time.Unix(1, 0))
	if err != nil {
		t.Fatal(err)
	}
	minimum, maximum := plan.Partitions[0].Weight, plan.Partitions[0].Weight
	for _, spec := range plan.Partitions[1:] {
		if spec.Weight < minimum {
			minimum = spec.Weight
		}
		if spec.Weight > maximum {
			maximum = spec.Weight
		}
	}
	if maximum-minimum > 37 {
		t.Fatalf("partition weights are imbalanced: min=%d max=%d", minimum, maximum)
	}
	for _, spec := range plan.Partitions {
		hot := 0
		for _, stock := range spec.Stocks {
			if stock.Hot {
				hot++
			}
		}
		if hot != 1 {
			t.Fatalf("partition %d has %d hot stocks", spec.ID, hot)
		}
	}
}

func TestPlanValidationRejectsDuplicateStockLocate(t *testing.T) {
	plan := Plan{
		Version:        PlanVersion,
		Source:         "source.itch",
		Strategy:       Strategy,
		PartitionCount: 2,
		CPUs:           []int{0, 1},
		Partitions: []Spec{
			{ID: 0, CPU: 0, Stocks: []StockSpec{{StockLocate: 1, Stock: "A", Market: "A-USDT"}}},
			{ID: 1, CPU: 1, Stocks: []StockSpec{{StockLocate: 1, Stock: "B", Market: "B-USDT"}}},
		},
	}
	if err := plan.Validate(); err == nil {
		t.Fatal("expected duplicate stock locate error")
	}
}

func TestPlanValidationRejectsCPUOrderMismatch(t *testing.T) {
	plan := Plan{
		Version:        PlanVersion,
		Source:         "source.itch",
		Strategy:       Strategy,
		PartitionCount: 2,
		CPUs:           []int{1, 0},
		Partitions: []Spec{
			{ID: 0, CPU: 0, Stocks: []StockSpec{{StockLocate: 1, Stock: "A", Market: "A-USDT"}}},
			{ID: 1, CPU: 1, Stocks: []StockSpec{{StockLocate: 2, Stock: "B", Market: "B-USDT"}}},
		},
	}
	if err := plan.Validate(); err == nil {
		t.Fatal("expected CPU order mismatch")
	}
}

func TestPlanValidationAllowsCPULaneOversubscription(t *testing.T) {
	plan := Plan{
		Version:        PlanVersion,
		Source:         "test",
		Strategy:       Strategy,
		PartitionCount: 2,
		CPUs:           []int{0, 0},
		Partitions: []Spec{
			{ID: 0, CPU: 0, Stocks: []StockSpec{{StockLocate: 1, Stock: "A", Market: "A-USDT"}}},
			{ID: 1, CPU: 0, Stocks: []StockSpec{{StockLocate: 2, Stock: "B", Market: "B-USDT"}}},
		},
	}
	if err := plan.Validate(); err != nil {
		t.Fatalf("CPU lane oversubscription rejected: %v", err)
	}
}
