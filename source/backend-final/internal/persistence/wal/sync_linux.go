//go:build linux

package wal

import (
	"os"
	"syscall"
)

func syncData(file *os.File) error {
	return syscall.Fdatasync(int(file.Fd()))
}
