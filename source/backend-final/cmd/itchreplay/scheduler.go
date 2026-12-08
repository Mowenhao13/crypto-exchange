package main

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"time"

	itchreplay "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/replay/itch"
	agilepool "github.com/Yiming1997/agilePool/v2"
	"golang.org/x/sync/semaphore"
)

type workerScheduler struct {
	ctx     context.Context
	cfg     config
	state   *runState
	workers []*replayWorker
	pool    *agilepool.Pool
	wg      sync.WaitGroup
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
	}
	limiter := semaphore.NewWeighted(cfg.maxInflightCommands)
	for _, worker := range workers {
		worker.limiter = limiter
	}
	state.setPoolStatsSource(scheduler.stats)
	return scheduler
}

func (s *workerScheduler) enqueue(
	ctx context.Context,
	worker *replayWorker,
	job replayJob,
) error {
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
				worker.cancelAll(s.ctx)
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
	if s == nil || s.pool == nil {
		return
	}
	s.pool.Close()
	s.pool.Wait()
	s.wg.Wait()
}

func (s *workerScheduler) runningWorkers() int64 {
	if s == nil || s.pool == nil {
		return 0
	}
	return s.pool.GetRunningWorkersNum()
}

func (s *workerScheduler) stats() replayPoolStats {
	if s == nil || s.pool == nil {
		return replayPoolStats{}
	}
	return replayPoolStats{
		Workers:  s.pool.GetRunningWorkersNum(),
		Idle:     s.pool.GetIdleWorkerCount(),
		Queued:   s.pool.GetQueuedTaskCount(),
		Pending:  s.pool.GetPendingTaskCount(),
		Capacity: s.pool.GetCapacity(),
	}
}
