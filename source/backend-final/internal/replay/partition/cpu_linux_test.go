//go:build linux

package partition

import (
	"testing"

	"golang.org/x/sys/unix"
)

func TestPinCurrentGoroutinePinsAndRestoresAffinity(t *testing.T) {
	cpus, err := AllowedCPUs()
	if err != nil {
		t.Fatal(err)
	}
	var before unix.CPUSet
	if err := unix.SchedGetaffinity(0, &before); err != nil {
		t.Fatal(err)
	}
	release, err := PinCurrentGoroutine(cpus[0])
	if err != nil {
		t.Fatal(err)
	}
	released := false
	defer func() {
		if !released {
			release()
		}
	}()
	var pinned unix.CPUSet
	if err := unix.SchedGetaffinity(0, &pinned); err != nil {
		t.Fatal(err)
	}
	if pinned.Count() != 1 || !pinned.IsSet(cpus[0]) {
		t.Fatalf("pinned affinity count=%d cpu=%d", pinned.Count(), cpus[0])
	}
	release()
	released = true
	var restored unix.CPUSet
	if err := unix.SchedGetaffinity(0, &restored); err != nil {
		t.Fatal(err)
	}
	if restored.Count() != before.Count() {
		t.Fatalf("restored affinity count=%d want=%d", restored.Count(), before.Count())
	}
}
