package marketdata

import (
	"testing"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/controlplane"
	cpK8s "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/controlplane/k8s"
)

type staticControl struct{ snapshot *controlplane.RouteSnapshot }

func (s staticControl) Snapshot() *controlplane.RouteSnapshot { return s.snapshot }

func TestShardFollowerReconnectsOnPrimaryChange(t *testing.T) {
	infra := cpK8s.NewInfrastructureStore(&cpK8s.InfrastructureConfig{Shards: map[string]cpK8s.ShardConfig{
		"shard-0": {
			ShardID: "shard-0", HeadlessService: "matching-hs", Namespace: "crypto-exchange",
			MarketPort: 43001, Replicas: 2, PodPrefix: "matching-s0",
		},
	}})
	f := NewShardFollower(staticControl{snapshot: &controlplane.RouteSnapshot{Shards: map[string]controlplane.ShardRoute{
		"shard-0": {ShardID: "shard-0", PrimaryID: "matching-s0-0", State: controlplane.ShardStateActive},
	}}}, infra, NewStream())
	f.reconcile(t.Context())
	f.mu.Lock()
	first := f.active["shard-0"].endpoint
	f.mu.Unlock()
	if first == "" {
		t.Fatal("first primary was not followed")
	}

	f.control = staticControl{snapshot: &controlplane.RouteSnapshot{Shards: map[string]controlplane.ShardRoute{
		"shard-0": {ShardID: "shard-0", PrimaryID: "matching-s0-1", State: controlplane.ShardStateActive},
	}}}
	f.reconcile(t.Context())
	f.mu.Lock()
	second := f.active["shard-0"].endpoint
	f.mu.Unlock()
	if second == "" || second == first {
		t.Fatalf("follower did not move from %s to new primary: %s", first, second)
	}
	f.closeAll()
}
