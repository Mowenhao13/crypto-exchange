//go:build !race

package engine

import "time"

const (
	linearizabilityStressRounds              = 24
	linearizabilityStressWorkers             = 10
	linearizabilityStressOperationsPerWorker = 6
	linearizabilityStressTimeout             = 5 * time.Second
)
