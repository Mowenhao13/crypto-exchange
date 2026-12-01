//go:build !linux

package filelock

import "os"

func tryLock(_ *os.File) (bool, error) {
	return false, ErrUnsupported
}

func unlock(_ *os.File) error {
	return nil
}
