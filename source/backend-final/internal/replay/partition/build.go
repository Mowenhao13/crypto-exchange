package partition

import (
	"fmt"
	"sort"
	"time"
)

func Build(
	source string,
	weights []StockWeight,
	partitionCount int,
	cpus []int,
	generatedAt time.Time,
) (Plan, error) {
	if source == "" {
		return Plan{}, fmt.Errorf("partition: source must not be empty")
	}
	if partitionCount <= 0 {
		return Plan{}, fmt.Errorf("partition: count must be positive")
	}
	if len(weights) < partitionCount {
		return Plan{}, fmt.Errorf(
			"partition: stocks=%d fewer than partitions=%d",
			len(weights),
			partitionCount,
		)
	}
	if len(cpus) < partitionCount {
		return Plan{}, fmt.Errorf(
			"partition: cpus=%d fewer than partitions=%d",
			len(cpus),
			partitionCount,
		)
	}
	items := append([]StockWeight(nil), weights...)
	sort.Slice(items, func(i, j int) bool {
		if items[i].PeakMessages1s != items[j].PeakMessages1s {
			return items[i].PeakMessages1s > items[j].PeakMessages1s
		}
		if items[i].TotalMessages != items[j].TotalMessages {
			return items[i].TotalMessages > items[j].TotalMessages
		}
		return items[i].StockLocate < items[j].StockLocate
	})

	partitions := make([]Spec, partitionCount)
	for i := range partitions {
		partitions[i] = Spec{
			ID:     i,
			CPU:    cpus[i],
			Stocks: make([]StockSpec, 0, (len(items)+partitionCount-1)/partitionCount),
		}
	}
	start := 0
	for i := 0; i < partitionCount; i++ {
		item := items[i]
		spec := StockSpec{
			StockLocate:    item.StockLocate,
			Stock:          item.Stock,
			Market:         item.Market,
			TotalMessages:  item.TotalMessages,
			PeakMessages1s: item.PeakMessages1s,
			Hot:            true,
		}
		partitions[i].Stocks = append(partitions[i].Stocks, spec)
		partitions[i].Weight += weight(item)
		partitions[i].PeakMessages1s += item.PeakMessages1s
		partitions[i].TotalMessages += item.TotalMessages
		start++
	}
	for _, item := range items[start:] {
		target := 0
		for i := 1; i < len(partitions); i++ {
			if partitions[i].Weight < partitions[target].Weight {
				target = i
			}
		}
		partitions[target].Stocks = append(partitions[target].Stocks, StockSpec{
			StockLocate:    item.StockLocate,
			Stock:          item.Stock,
			Market:         item.Market,
			TotalMessages:  item.TotalMessages,
			PeakMessages1s: item.PeakMessages1s,
		})
		partitions[target].Weight += weight(item)
		partitions[target].PeakMessages1s += item.PeakMessages1s
		partitions[target].TotalMessages += item.TotalMessages
	}
	for i := range partitions {
		sort.Slice(partitions[i].Stocks, func(a, b int) bool {
			return partitions[i].Stocks[a].StockLocate < partitions[i].Stocks[b].StockLocate
		})
	}
	plan := Plan{
		Version:        PlanVersion,
		Source:         source,
		Strategy:       Strategy,
		GeneratedAt:    generatedAt.UTC().Format(time.RFC3339Nano),
		PartitionCount: partitionCount,
		CPUs:           append([]int(nil), cpus[:partitionCount]...),
		Partitions:     partitions,
	}
	if err := plan.Validate(); err != nil {
		return Plan{}, err
	}
	return plan, nil
}

func weight(stock StockWeight) int64 {
	if stock.PeakMessages1s > 0 {
		return stock.PeakMessages1s
	}
	return stock.TotalMessages
}
