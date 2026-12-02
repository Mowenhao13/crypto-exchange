//go:build race

package engine

import "time"

const (
	linearizabilityStressRounds              = 16
	linearizabilityStressWorkers             = 8
	linearizabilityStressOperationsPerWorker = 6
	linearizabilityStressTimeout             = 10 * time.Second
)
