package etcd

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/controlplane"
)

func TestRouteSnapshotApplyPutAndDelete(t *testing.T) {
	snap := emptySnapshot()
	if snap.TradingMode != controlplane.TradingModeNormal {
		t.Fatalf("expected default trading mode NORMAL, got %s", snap.TradingMode)
	}

	applyPut(snap, []byte(TradingModeKey()), []byte("CANCEL_ONLY"))
	if snap.TradingMode != controlplane.TradingModeCancelOnly {
		t.Fatalf("expected CANCEL_ONLY, got %s", snap.TradingMode)
	}

	metaBytes, _ := json.Marshal(controlplane.Market{Symbol: "BTC-USDT", ShardID: "shard-0", Status: "ACTIVE"})
	applyPut(snap, []byte(MarketMetaKey("BTC-USDT")), metaBytes)

	leaderBytes, _ := json.Marshal(controlplane.ShardLeader{
		ShardID:       "shard-0",
		PrimaryID:     "core-0a",
		Endpoint:      "127.0.0.1:41001",
		ReplEndpoint:  "127.0.0.1:42001",
		Epoch:         7,
		LeaseRevision: 7,
		State:         controlplane.ShardStateActive,
	})
	applyPut(snap, []byte(ShardLeaderKey("shard-0")), leaderBytes)

	rc := &RouteCache{}
	rc.snapshot.Store(snap)

	route, ok := rc.LookupMarketRoute("BTC-USDT")
	if !ok {
		t.Fatal("expected BTC-USDT route to resolve")
	}
	if route.Epoch != 7 || route.Endpoint != "127.0.0.1:41001" {
		t.Fatalf("unexpected route: %+v", route)
	}

	snap2 := cloneSnapshot(snap)
	applyDelete(snap2, []byte(ShardLeaderKey("shard-0")))
	applyDelete(snap2, []byte(TradingModeKey()))
	rc.snapshot.Store(snap2)

	if _, ok := rc.LookupMarketRoute("BTC-USDT"); ok {
		t.Fatal("expected shard-0 route to be deleted")
	}
	if rc.TradingMode() != controlplane.TradingModeNormal {
		t.Fatalf("expected NORMAL after delete, got %s", rc.TradingMode())
	}
}

func TestControlPlaneIntegration(t *testing.T) {
	rawEndpoints := strings.TrimSpace(os.Getenv("ETCD_TEST_ENDPOINTS"))
	if rawEndpoints == "" {
		t.Skip("set ETCD_TEST_ENDPOINTS to run live etcd integration test")
	}

	cfg := Config{
		Endpoints:   strings.Split(rawEndpoints, ","),
		DialTimeout: 3 * time.Second,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	cp, err := NewControlPlane(ctx, cfg)
	if err != nil {
		t.Fatalf("NewControlPlane: %v", err)
	}
	defer cp.Close()

	if err := cp.RawClient().Healthy(ctx); err != nil {
		t.Fatalf("Healthy: %v", err)
	}

	shardID := "shard-test-btc"
	elector := NewShardElector(cp.RawClient())
	lead1, err := elector.Campaign(ctx, shardID, "node-a", "127.0.0.1:41001", "127.0.0.1:42001", 5)
	if err != nil {
		t.Fatalf("Campaign node-a: %v", err)
	}
	epoch1 := lead1.Epoch()
	if epoch1 == 0 {
		t.Fatal("expected non-zero epoch")
	}

	waitUntil(t, 3*time.Second, func() bool {
		r, ok := cp.LookupShard(shardID)
		return ok && r.PrimaryID == "node-a" && r.Epoch == epoch1
	})

	if err := lead1.Resign(); err != nil {
		t.Fatalf("Resign node-a: %v", err)
	}

	lead2, err := elector.Campaign(ctx, shardID, "node-b", "127.0.0.1:41002", "127.0.0.1:42002", 5)
	if err != nil {
		t.Fatalf("Campaign node-b: %v", err)
	}
	defer func() { _ = lead2.Resign() }()

	if lead2.Epoch() <= epoch1 {
		t.Fatalf("expected strictly monotonic epoch: epoch1=%d, epoch2=%d", epoch1, lead2.Epoch())
	}
	if lead1.Epoch() == 0 || lead2.Epoch() == 0 {
		t.Fatal("expected election revisions to provide non-zero epochs")
	}
	leader, ok := cp.LookupShard(shardID)
	if !ok {
		t.Fatal("expected authoritative leader state")
	}
	if leader.PrimaryID != "node-b" || leader.Endpoint != "127.0.0.1:41002" || leader.ReplEndpoint != "127.0.0.1:42002" {
		t.Fatalf("unexpected authoritative leader record: %+v", leader)
	}
	if leader.Epoch != lead2.Epoch() || leader.LeaseRevision != lead2.Epoch() {
		t.Fatalf("leader epoch mismatch: leader=%+v elected=%d", leader, lead2.Epoch())
	}

	waitUntil(t, 3*time.Second, func() bool {
		r, ok := cp.LookupShard(shardID)
		return ok && r.PrimaryID == "node-b" && r.Epoch == lead2.Epoch()
	})
}

func waitUntil(t *testing.T, timeout time.Duration, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("condition not met before timeout")
}
