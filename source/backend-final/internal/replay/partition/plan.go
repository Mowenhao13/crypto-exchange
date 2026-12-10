package partition

import (
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strconv"
)

const (
	PlanVersion = 1
	Strategy    = "peak-1s-lpt-v1"
)

type Plan struct {
	Version        int    `json:"version"`
	Source         string `json:"source"`
	Strategy       string `json:"strategy"`
	GeneratedAt    string `json:"generated_at"`
	PartitionCount int    `json:"partition_count"`
	CPUs           []int  `json:"cpus"`
	Partitions     []Spec `json:"partitions"`
}

type Spec struct {
	ID             int         `json:"id"`
	CPU            int         `json:"cpu"`
	Weight         int64       `json:"weight"`
	PeakMessages1s int64       `json:"peak_messages_1s"`
	TotalMessages  int64       `json:"total_messages"`
	Stocks         []StockSpec `json:"stocks"`
}

type StockSpec struct {
	StockLocate    uint16 `json:"stock_locate"`
	Stock          string `json:"stock"`
	Market         string `json:"market"`
	TotalMessages  int64  `json:"total_messages"`
	PeakMessages1s int64  `json:"peak_messages_1s"`
	Hot            bool   `json:"hot,omitempty"`
}

func Load(path string) (Plan, error) {
	contents, err := os.ReadFile(path)
	if err != nil {
		return Plan{}, fmt.Errorf("partition: read plan: %w", err)
	}
	var plan Plan
	if err := json.Unmarshal(contents, &plan); err != nil {
		return Plan{}, fmt.Errorf("partition: decode plan: %w", err)
	}
	if err := plan.Validate(); err != nil {
		return Plan{}, err
	}
	return plan, nil
}

func Write(path string, plan Plan) error {
	if err := plan.Validate(); err != nil {
		return err
	}
	contents, err := json.MarshalIndent(plan, "", "  ")
	if err != nil {
		return fmt.Errorf("partition: encode plan: %w", err)
	}
	contents = append(contents, '\n')
	tempPath := path + ".tmp"
	file, err := os.OpenFile(tempPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o640)
	if err != nil {
		return fmt.Errorf("partition: create plan: %w", err)
	}
	writeErr := error(nil)
	if _, err := file.Write(contents); err != nil {
		writeErr = err
	} else if err := file.Sync(); err != nil {
		writeErr = err
	}
	closeErr := file.Close()
	if writeErr != nil {
		return fmt.Errorf("partition: write plan: %w", writeErr)
	}
	if closeErr != nil {
		return fmt.Errorf("partition: close plan: %w", closeErr)
	}
	if err := os.Rename(tempPath, path); err != nil {
		return fmt.Errorf("partition: publish plan: %w", err)
	}
	return nil
}

func (p Plan) Validate() error {
	if p.Version != PlanVersion {
		return fmt.Errorf("partition: unsupported plan version %d", p.Version)
	}
	if p.Source == "" {
		return fmt.Errorf("partition: source must not be empty")
	}
	if p.PartitionCount <= 0 || len(p.Partitions) != p.PartitionCount {
		return fmt.Errorf(
			"partition: count=%d partitions=%d",
			p.PartitionCount,
			len(p.Partitions),
		)
	}
	if len(p.CPUs) != p.PartitionCount {
		return fmt.Errorf(
			"partition: count=%d cpus=%d",
			p.PartitionCount,
			len(p.CPUs),
		)
	}
	if p.Strategy != Strategy {
		return fmt.Errorf("partition: unsupported strategy %q", p.Strategy)
	}
	seenStocks := make(map[uint16]struct{})
	seenMarkets := make(map[string]struct{})
	seenCPUs := make(map[int]struct{})
	for index, spec := range p.Partitions {
		if spec.ID != index {
			return fmt.Errorf("partition: partition[%d] id=%d", index, spec.ID)
		}
		if p.CPUs[index] != spec.CPU {
			return fmt.Errorf(
				"partition: partition[%d] cpu=%d plan cpus[%d]=%d",
				index,
				spec.CPU,
				index,
				p.CPUs[index],
			)
		}
		if spec.CPU < 0 {
			return fmt.Errorf("partition: partition %d invalid CPU %d", spec.ID, spec.CPU)
		}
		if _, duplicate := seenCPUs[spec.CPU]; duplicate {
			return fmt.Errorf("partition: duplicate CPU %d", spec.CPU)
		}
		seenCPUs[spec.CPU] = struct{}{}
		if len(spec.Stocks) == 0 {
			return fmt.Errorf("partition: partition %d has no stocks", spec.ID)
		}
		for _, stock := range spec.Stocks {
			if stock.Stock == "" || stock.Market == "" {
				return fmt.Errorf("partition: invalid stock %+v", stock)
			}
			if _, duplicate := seenStocks[stock.StockLocate]; duplicate {
				return fmt.Errorf("partition: duplicate stock locate %d", stock.StockLocate)
			}
			if _, duplicate := seenMarkets[stock.Market]; duplicate {
				return fmt.Errorf("partition: duplicate market %q", stock.Market)
			}
			seenStocks[stock.StockLocate] = struct{}{}
			seenMarkets[stock.Market] = struct{}{}
		}
	}
	return nil
}

func (p Plan) PartitionByStock() map[uint16]int {
	result := make(map[uint16]int)
	for _, spec := range p.Partitions {
		for _, stock := range spec.Stocks {
			result[stock.StockLocate] = spec.ID
		}
	}
	return result
}

func (p Plan) CPUSet() []int {
	cpus := append([]int(nil), p.CPUs...)
	sort.Ints(cpus)
	return cpus
}

func ChunkFilename(partitionID int) string {
	id := strconv.Itoa(partitionID)
	for len(id) < 3 {
		id = "0" + id
	}
	return "partition-" + id + ".itch"
}
