package filelock

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
)

var (
	ErrLocked      = errors.New("filelock: directory is locked by another process")
	ErrUnsupported = errors.New("filelock: exclusive locks are unsupported")
)

type Lock struct {
	file *os.File
	path string
}

func Acquire(dir, name string) (*Lock, error) {
	if dir == "" || name == "" {
		return nil, fmt.Errorf("filelock: directory and name are required")
	}
	path := filepath.Join(dir, name)
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("filelock: open %s: %w", path, err)
	}
	ok, err := tryLock(file)
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	if !ok {
		_ = file.Close()
		return nil, fmt.Errorf("%w: %s", ErrLocked, path)
	}

	if err := file.Truncate(0); err == nil {
		_, _ = file.Seek(0, 0)
		_, _ = file.WriteString(strconv.Itoa(os.Getpid()) + "\n")
		_ = file.Sync()
	}
	return &Lock{file: file, path: path}, nil
}

func (l *Lock) Path() string {
	if l == nil {
		return ""
	}
	return l.path
}

func (l *Lock) Close() error {
	if l == nil || l.file == nil {
		return nil
	}
	unlockErr := unlock(l.file)
	closeErr := l.file.Close()
	l.file = nil
	if unlockErr != nil {
		return fmt.Errorf("filelock: unlock: %w", unlockErr)
	}
	if closeErr != nil {
		return fmt.Errorf("filelock: close: %w", closeErr)
	}
	return nil
}
