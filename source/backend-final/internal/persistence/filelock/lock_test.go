package filelock

import (
	"errors"
	"testing"
)

func TestExclusiveDirectoryLock(t *testing.T) {
	dir := t.TempDir()
	first, err := Acquire(dir, "test.lock")
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	if _, err := Acquire(dir, "test.lock"); !errors.Is(err, ErrLocked) {
		t.Fatalf("expected locked error, got %v", err)
	}
}

func TestLockReleaseAllowsReacquire(t *testing.T) {
	dir := t.TempDir()
	first, err := Acquire(dir, "test.lock")
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	second, err := Acquire(dir, "test.lock")
	if err != nil {
		t.Fatal(err)
	}
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
}
