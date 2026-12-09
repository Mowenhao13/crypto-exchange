//go:build linux

package partition

import (
	"fmt"
	"runtime"

	"golang.org/x/sys/unix"
)

func AllowedCPUs() ([]int, error) {
	var mask unix.CPUSet
	if err := unix.SchedGetaffinity(0, &mask); err != nil {
		return nil, fmt.Errorf("partition: get CPU affinity: %w", err)
	}
	cpus := make([]int, 0, len(mask)*8)
	for cpu := 0; cpu < len(mask)*64; cpu++ {
		if mask.IsSet(cpu) {
			cpus = append(cpus, cpu)
		}
	}
	if len(cpus) == 0 {
		return nil, fmt.Errorf("partition: process has no allowed CPUs")
	}
	return cpus, nil
}

func PinCurrentGoroutine(cpu int) (func(), error) {
	runtime.LockOSThread()
	var original unix.CPUSet
	if err := unix.SchedGetaffinity(0, &original); err != nil {
		runtime.UnlockOSThread()
		return nil, fmt.Errorf("partition: snapshot CPU affinity: %w", err)
	}
	var mask unix.CPUSet
	mask.Set(cpu)
	if err := unix.SchedSetaffinity(0, &mask); err != nil {
		runtime.UnlockOSThread()
		return nil, fmt.Errorf("partition: pin to CPU %d: %w", cpu, err)
	}
	return func() {
		_ = unix.SchedSetaffinity(0, &original)
		runtime.UnlockOSThread()
	}, nil
}
