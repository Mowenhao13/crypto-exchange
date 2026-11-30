//go:build linux

package main

import (
	"fmt"

	"github.com/tezc/goperf"
)

func startCacheCollection(events []string) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("%v", recovered)
		}
	}()

	for _, counter := range goperf.Counters {
		goperf.Disable(counter.Name)
	}
	for _, event := range events {
		goperf.Enable(event)
	}
	goperf.Start()
	return nil
}

func endCacheCollection() (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("%v", recovered)
		}
	}()
	goperf.End()
	return nil
}
