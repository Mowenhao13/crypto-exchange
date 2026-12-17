package marketdata

import (
	"context"
	"sync"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/controlplane"
	cpK8s "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/controlplane/k8s"
	"github.com/sirupsen/logrus"
)

// ShardFollower dynamically attaches to the active primary of every shard
// using the local control-plane snapshot and static K3s infrastructure.
type ShardFollower struct {
	control interface {
		Snapshot() *controlplane.RouteSnapshot
	}
	infra  *cpK8s.InfrastructureStore
	stream *Stream

	mu      sync.Mutex
	active  map[string]follower
	wg      sync.WaitGroup
	lastSeq map[string]uint64
}

type follower struct {
	endpoint string
	cancel   context.CancelFunc
}

func NewShardFollower(control interface {
	Snapshot() *controlplane.RouteSnapshot
}, infra *cpK8s.InfrastructureStore, stream *Stream) *ShardFollower {
	return &ShardFollower{
		control: control,
		infra:   infra,
		stream:  stream,
		active:  make(map[string]follower),
		lastSeq: make(map[string]uint64),
	}
}

func (f *ShardFollower) Run(ctx context.Context) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		f.reconcile(ctx)
		select {
		case <-ctx.Done():
			f.closeAll()
			return
		case <-ticker.C:
		}
	}
}

func (f *ShardFollower) reconcile(ctx context.Context) {
	if f.control == nil || f.infra == nil || f.stream == nil {
		return
	}
	snapshot := f.control.Snapshot()
	if snapshot == nil {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	seen := make(map[string]struct{}, len(snapshot.Shards))
	for shardID, route := range snapshot.Shards {
		if route.State != controlplane.ShardStateActive || route.PrimaryID == "" {
			continue
		}
		seen[shardID] = struct{}{}
		shardCfg, ok := f.infra.LookupShard(shardID)
		if !ok || shardCfg.MarketPort <= 0 {
			continue
		}
		endpoint := shardCfg.PodMarketEndpoint(route.PrimaryID)
		if endpoint == "" {
			continue
		}
		if current, ok := f.active[shardID]; ok {
			if current.endpoint == endpoint {
				continue
			}
			// Primary changed. Stop the old stream before attaching to the new
			// endpoint so no stale-epoch events after cutover are projected.
			current.cancel()
			delete(f.active, shardID)
		}
		shardCtx, cancel := context.WithCancel(ctx)
		f.active[shardID] = follower{endpoint: endpoint, cancel: cancel}
		f.wg.Add(1)
		go func(shard, endpoint string, stream *Stream) {
			defer f.wg.Done()
			for shardCtx.Err() == nil {
				if err := FollowMarketStream(shardCtx, endpoint, stream); err != nil && shardCtx.Err() == nil {
					f.noteFailure(shard, err)
					time.Sleep(time.Second)
				}
			}
		}(shardID, endpoint, f.stream)
	}
	for shardID, current := range f.active {
		if _, ok := seen[shardID]; !ok {
			current.cancel()
			delete(f.active, shardID)
		}
	}
}

func (f *ShardFollower) noteFailure(shard string, err error) {
	f.mu.Lock()
	_, known := f.active[shard]
	f.mu.Unlock()
	if !known {
		return
	}
	logrus.WithError(err).WithField("shard", shard).Warn("market stream reconnect")
}

func (f *ShardFollower) closeAll() {
	f.mu.Lock()
	for shard, current := range f.active {
		current.cancel()
		delete(f.active, shard)
	}
	f.mu.Unlock()
	f.wg.Wait()
}
