package k8s

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

// InfrastructureStore holds an immutable K3s infrastructure snapshot.
// Hot-path readers use atomic.Pointer and never call the K3s API.
type InfrastructureStore struct {
	snap   atomic.Pointer[InfrastructureConfig]
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// NewInfrastructureStore constructs an infrastructure-only static config store.
func NewInfrastructureStore(initial *InfrastructureConfig) *InfrastructureStore {
	cs := &InfrastructureStore{}
	if initial == nil {
		initial = &InfrastructureConfig{Shards: make(map[string]ShardConfig)}
	}
	cs.snap.Store(normalizeInfrastructure(initial))
	return cs
}

func normalizeInfrastructure(cfg *InfrastructureConfig) *InfrastructureConfig {
	out := &InfrastructureConfig{Shards: make(map[string]ShardConfig, len(cfg.Shards))}
	for k, v := range cfg.Shards {
		out.Shards[k] = v
	}
	return out
}

// StartFileWatcher loads path immediately and polls for Kubelet ConfigMap symlink updates.
func (cs *InfrastructureStore) StartFileWatcher(ctx context.Context, path string, interval time.Duration) error {
	if interval <= 0 {
		interval = time.Second
	}
	sum, err := cs.loadFile(path)
	if err != nil {
		return err
	}

	wCtx, cancel := context.WithCancel(ctx)
	cs.cancel = cancel
	cs.wg.Add(1)
	go func() {
		defer cs.wg.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		lastSum := sum
		for {
			select {
			case <-wCtx.Done():
				return
			case <-ticker.C:
				raw, err := os.ReadFile(path)
				if err != nil {
					continue
				}
				curSum := sha256.Sum256(raw)
				if curSum == lastSum {
					continue
				}
				var parsed InfrastructureConfig
				if err := json.Unmarshal(raw, &parsed); err == nil {
					cs.snap.Store(normalizeInfrastructure(&parsed))
					lastSum = curSum
				}
			}
		}
	}()
	return nil
}

func (cs *InfrastructureStore) loadFile(path string) ([32]byte, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return [32]byte{}, err
	}
	var parsed InfrastructureConfig
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return [32]byte{}, err
	}
	cs.snap.Store(normalizeInfrastructure(&parsed))
	return sha256.Sum256(raw), nil
}

// Close stops the background file watcher.
func (cs *InfrastructureStore) Close() {
	if cs.cancel != nil {
		cs.cancel()
	}
	cs.wg.Wait()
}

// Snapshot returns the current immutable infrastructure snapshot.
func (cs *InfrastructureStore) Snapshot() *InfrastructureConfig {
	return cs.snap.Load()
}

// LookupShard returns static K3s infrastructure metadata for shardID.
func (cs *InfrastructureStore) LookupShard(shardID string) (ShardConfig, bool) {
	sc, ok := cs.snap.Load().Shards[shardID]
	return sc, ok
}
