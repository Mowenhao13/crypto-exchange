package httpapi

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"strconv"
	"sync"
	"time"

	agilepool "github.com/Yiming1997/agilePool/v2"
)

const (
	defaultBatchPoolWorkers      = 4_096
	defaultBatchPoolBurstWorkers = 2_048
	defaultBatchPoolQueueDepth   = 65_536
	defaultBatchPoolWarmWorkers  = 64
	batchInlineThreshold         = 256
	batchTaskChunkSize           = 256
)

type batchPoolConfig struct {
	workers      int64
	burstWorkers int64
	queueDepth   int64
	warmWorkers  int
}

func batchPoolConfigFromEnv() (batchPoolConfig, error) {
	config := batchPoolConfig{
		workers:      defaultBatchPoolWorkers,
		burstWorkers: defaultBatchPoolBurstWorkers,
		queueDepth:   defaultBatchPoolQueueDepth,
		warmWorkers:  defaultBatchPoolWarmWorkers,
	}
	var err error
	if config.workers, err = batchPoolPositiveInt64(
		"EXCHANGE_BATCH_POOL_WORKERS",
		config.workers,
	); err != nil {
		return batchPoolConfig{}, err
	}
	if config.burstWorkers, err = batchPoolPositiveInt64(
		"EXCHANGE_BATCH_POOL_BURST_WORKERS",
		config.burstWorkers,
	); err != nil {
		return batchPoolConfig{}, err
	}
	if config.queueDepth, err = batchPoolPositiveInt64(
		"EXCHANGE_BATCH_POOL_QUEUE_DEPTH",
		config.queueDepth,
	); err != nil {
		return batchPoolConfig{}, err
	}
	warmWorkers, err := batchPoolPositiveInt64(
		"EXCHANGE_BATCH_POOL_WARM_WORKERS",
		int64(config.warmWorkers),
	)
	if err != nil {
		return batchPoolConfig{}, err
	}
	config.warmWorkers = int(warmWorkers)
	if config.burstWorkers > config.workers {
		config.burstWorkers = config.workers
	}
	return config, nil
}

func batchPoolPositiveInt64(name string, fallback int64) (int64, error) {
	value := os.Getenv(name)
	if value == "" {
		return fallback, nil
	}
	parsed, err := strconv.ParseInt(value, 10, 64)
	if err != nil || parsed <= 0 {
		return 0, fmt.Errorf("gateway: %s must be a positive integer", name)
	}
	return parsed, nil
}

// batchExecutor is the adaptive, task-count-driven worker layer for ordered
// UDS batches. Ordering is imposed by the caller's indexed result slices and
// the sequencer batch admission; the pool only runs preflight work.
type batchExecutor struct {
	pool      *agilepool.Pool
	errorPool sync.Pool
}

type batchPoolStats struct {
	RunningWorkers int64
	IdleWorkers    int64
	QueuedTasks    int64
	PendingTasks   int64
	Capacity       int64
}

func newBatchExecutor(config batchPoolConfig) *batchExecutor {
	queueShards := min(runtime.GOMAXPROCS(0), 32)
	pool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(config.workers),
		agilepool.WithTaskQueueSize(config.queueDepth),
		agilepool.WithTaskQueueShards(queueShards),
		agilepool.WithWarmIdleWorkers(config.warmWorkers),
		agilepool.WithCleanPeriod(250*time.Millisecond),
		agilepool.WithSubmitDrivenGrowth(true),
		agilepool.WithBurstSpawnLimit(int(config.burstWorkers)),
		agilepool.WithBacklogScaling(),
		agilepool.WithScalerPeriod(5*time.Millisecond),
		agilepool.WithDrainHorizon(5*time.Millisecond),
		agilepool.WithBlockMode(agilepool.NONBLOCK),
	))
	return &batchExecutor{pool: pool}
}

func (e *batchExecutor) run(ctx context.Context, count int, work func(int) error) error {
	if e == nil || e.pool == nil || count <= 0 {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if count < batchInlineThreshold {
		for i := 0; i < count; i++ {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := work(i); err != nil {
				return err
			}
		}
		return nil
	}

	taskCount := (count + batchTaskChunkSize - 1) / batchTaskChunkSize
	errs := e.acquireErrors(count)
	defer e.releaseErrors(errs)
	var waitGroup sync.WaitGroup
	waitGroup.Add(taskCount)
	for taskIndex := 0; taskIndex < taskCount; taskIndex++ {
		taskIndex := taskIndex
		if err := ctx.Err(); err != nil {
			for i := taskIndex * batchTaskChunkSize; i < min((taskIndex+1)*batchTaskChunkSize, count); i++ {
				errs[i] = err
			}
			waitGroup.Done()
			continue
		}
		task := agilepool.TaskFunc(func() error {
			defer waitGroup.Done()
			start := taskIndex * batchTaskChunkSize
			end := min(start+batchTaskChunkSize, count)
			for i := start; i < end; i++ {
				if err := work(i); err != nil {
					errs[i] = err
					return nil
				}
			}
			return nil
		})
		e.pool.Submit(task)
	}
	waitGroup.Wait()
	for i := range errs {
		if errs[i] != nil {
			return errs[i]
		}
	}
	return nil
}

func (e *batchExecutor) acquireErrors(size int) []error {
	if value := e.errorPool.Get(); value != nil {
		errs := value.([]error)
		if cap(errs) >= size {
			errs = errs[:size]
			clear(errs)
			return errs
		}
	}
	return make([]error, size)
}

func (e *batchExecutor) releaseErrors(errs []error) {
	clear(errs)
	if cap(errs) == 0 || cap(errs) > defaultBatchPoolQueueDepth {
		return
	}
	e.errorPool.Put(errs[:0])
}

func (e *batchExecutor) close() {
	if e == nil || e.pool == nil {
		return
	}
	e.pool.Close()
	e.pool.Wait()
}

func (e *batchExecutor) runningWorkers() int64 {
	if e == nil || e.pool == nil {
		return 0
	}
	return e.pool.GetRunningWorkersNum()
}

func (e *batchExecutor) stats() batchPoolStats {
	if e == nil || e.pool == nil {
		return batchPoolStats{}
	}
	return batchPoolStats{
		RunningWorkers: e.pool.GetRunningWorkersNum(),
		IdleWorkers:    e.pool.GetIdleWorkerCount(),
		QueuedTasks:    e.pool.GetQueuedTaskCount(),
		PendingTasks:   e.pool.GetPendingTaskCount(),
		Capacity:       e.pool.GetCapacity(),
	}
}
