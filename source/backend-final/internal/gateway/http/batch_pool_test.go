package httpapi

import (
	"context"
	"sync/atomic"
	"testing"
)

func TestBatchExecutorProcessesLargeBatchInChunks(t *testing.T) {
	executor := newBatchExecutor(batchPoolConfig{
		workers:      64,
		burstWorkers: 64,
		queueDepth:   1_024,
		warmWorkers:  32,
	})
	defer executor.close()

	const tasks = 1_200
	var executed atomic.Int64
	if err := executor.run(context.Background(), tasks, func(int) error {
		executed.Add(1)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if executed.Load() != tasks {
		t.Fatalf("executed tasks=%d want=%d", executed.Load(), tasks)
	}
}
