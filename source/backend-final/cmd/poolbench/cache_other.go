//go:build !linux

package main

import "fmt"

func startCacheCollection([]string) error {
	return fmt.Errorf("goperf cache counters require linux")
}

func endCacheCollection() error {
	return nil
}
