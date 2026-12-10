package main

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"time"

	itchreplay "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/replay/itch"
	agilepool "github.com/Yiming1997/agilePool/v2"
	"golang.org/x/sync/semaphore"
)

type workerScheduler struct {
	ctx       context.Context
	cfg       config
	state     *runState
	workers   []*replayWorker
	pool      *agilepool.Pool
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	dedicated bool
	rate      *adaptiveRateLimiter
}

func newPartitionScheduler(
	ctx context.Context,
	cfg config,
	state *runState,
	workers []*replayWorker,
) (*workerScheduler, error) {
	schedulerCtx, cancel := context.WithCancel(ctx)
	scheduler := &workerScheduler{
		ctx:       schedulerCtx,
		cfg:       cfg,
		state:     state,
		workers:   workers,
		cancel:    cancel,
		dedicated: true,
		rate:      newAdaptiveRateLimiter(cfg, state),
	}
	started := make(chan error, len(workers))
	for _, worker := range workers {
		worker.limiter = semaphore.NewWeighted(cfg.maxInflightCommands)
		worker.rateLimiter = scheduler.rate
		scheduler.wg.Add(1)
		go func(worker *replayWorker) {
			defer scheduler.wg.Done()
			worker.runPartition(schedulerCtx, started)
		}(worker)
	}
	var startErr error
	for range workers {
		if err := <-started; err != nil && startErr == nil {
			startErr = err
		}
	}
	if startErr != nil {
		cancel()
		scheduler.wg.Wait()
		return scheduler, fmt.Errorf("start replay partitions: %w", startErr)
	}
	state.setPoolStatsSource(scheduler.stats)
	return scheduler, nil
}

func newWorkerScheduler(
	ctx context.Context,
	cfg config,
	state *runState,
	workers []*replayWorker,
) *workerScheduler {
	queueShards := min(runtime.GOMAXPROCS(0), 32)
	pool := agilepool.NewPool(agilepool.NewConfig(
		agilepool.WithWorkerNumCapacity(cfg.workerPoolCapacity),
		agilepool.WithTaskQueueSize(int64(cfg.queueDepth)),
		agilepool.WithTaskQueueShards(queueShards),
		agilepool.WithWarmIdleWorkers(64),
		agilepool.WithCleanPeriod(250*time.Millisecond),
		agilepool.WithSubmitDrivenGrowth(true),
		agilepool.WithBurstSpawnLimit(cfg.workerPoolBurst),
		agilepool.WithBacklogScaling(),
		agilepool.WithScalerPeriod(5*time.Millisecond),
		agilepool.WithDrainHorizon(5*time.Millisecond),
		agilepool.WithBlockMode(agilepool.BLOCK),
	))
	scheduler := &workerScheduler{
		ctx:     ctx,
		cfg:     cfg,
		state:   state,
		workers: workers,
		pool:    pool,
		rate:    newAdaptiveRateLimiter(cfg, state),
	}
	limiter := semaphore.NewWeighted(cfg.maxInflightCommands)
	for _, worker := range workers {
		worker.limiter = limiter
		worker.rateLimiter = scheduler.rate
	}
	state.setPoolStatsSource(scheduler.stats)
	return scheduler
}

func (s *workerScheduler) enqueue(
	ctx context.Context,
	worker *replayWorker,
	job replayJob,
) error {
	if s.dedicated {
		if !worker.partitionQueue.PublishContext(ctx, job) {
			return ctx.Err()
		}
		return nil
	}
	s.state.queueDepth.Add(1)
	select {
	case worker.queue <- job:
	case <-ctx.Done():
		s.state.queueDepth.Add(-1)
		return ctx.Err()
	}
	s.schedule(worker)
	return nil
}

func (s *workerScheduler) schedule(worker *replayWorker) {
	if s.dedicated {
		return
	}
	worker.scheduleMu.Lock()
	if worker.scheduled {
		worker.scheduleMu.Unlock()
		return
	}
	worker.scheduled = true
	worker.scheduleMu.Unlock()

	s.wg.Add(1)
	task := agilepool.TaskFunc(func() error {
		defer s.wg.Done()
		s.drain(worker)
		return nil
	})
	s.pool.Submit(task)
}

func (s *workerScheduler) drain(worker *replayWorker) {
	for {
		select {
		case <-s.ctx.Done():
			worker.scheduleMu.Lock()
			worker.scheduled = false
			worker.scheduleMu.Unlock()
			return
		case job, ok := <-worker.queue:
			if !ok {
				worker.scheduleMu.Lock()
				worker.scheduled = false
				worker.scheduleMu.Unlock()
				return
			}
			s.state.queueDepth.Add(-1)
			resetDone, err := worker.processQueuedBatch(s.ctx, job)
			if err != nil {
				if errors.Is(err, context.Canceled) ||
					errors.Is(err, context.DeadlineExceeded) && s.ctx.Err() != nil {
					continue
				}
				worker.recordError(err, itchreplay.Message{})
			}
			if resetDone != nil {
				resetDone <- worker.cancelAll(s.ctx)
				close(resetDone)
			}
		default:
			worker.scheduleMu.Lock()
			if len(worker.queue) == 0 {
				worker.scheduled = false
				worker.scheduleMu.Unlock()
				return
			}
			worker.scheduleMu.Unlock()
		}
	}
}

func (s *workerScheduler) close() {
	if s == nil {
		return
	}
	if s.dedicated {
		s.cancel()
		s.wg.Wait()
		return
	}
	if s.pool == nil {
		return
	}
	s.pool.Close()
	s.pool.Wait()
	s.wg.Wait()
}

func (s *workerScheduler) runningWorkers() int64 {
	if s == nil {
		return 0
	}
	if s.dedicated {
		return int64(len(s.workers))
	}
	if s.pool == nil {
		return 0
	}
	return s.pool.GetRunningWorkersNum()
}

func (s *workerScheduler) stats() replayPoolStats {
	if s == nil {
		return replayPoolStats{}
	}
	if s.dedicated {
		var pending int64
		for _, worker := range s.workers {
			pending += worker.queued()
		}
		return replayPoolStats{
			Workers:    int64(len(s.workers)),
			Queued:     pending,
			Pending:    pending,
			Capacity:   int64(len(s.workers)),
			QueueDepth: pending,
			Dedicated:  true,
		}
	}
	if s.pool == nil {
		return replayPoolStats{}
	}
	return replayPoolStats{
		Workers:    s.pool.GetRunningWorkersNum(),
		Idle:       s.pool.GetIdleWorkerCount(),
		Queued:     s.pool.GetQueuedTaskCount(),
		Pending:    s.pool.GetPendingTaskCount(),
		Capacity:   s.pool.GetCapacity(),
		QueueDepth: s.state.queueDepth.Load(),
	}
}
