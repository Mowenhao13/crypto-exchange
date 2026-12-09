//go:build !linux

package partition

import (
	"fmt"
	"runtime"
)

func AllowedCPUs() ([]int, error) {
	cpus := make([]int, runtime.NumCPU())
	for i := range cpus {
		cpus[i] = i
	}
	return cpus, nil
}

func PinCurrentGoroutine(int) (func(), error) {
	return nil, fmt.Errorf("partition: CPU pinning is only supported on Linux")
}
