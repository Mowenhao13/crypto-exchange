package etcd

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"
)

func TestRouteSnapshotApplyPutAndDelete(t *testing.T) {
	snap := emptySnapshot()
	if snap.TradingMode != TradingModeNormal {
		t.Fatalf("expected default trading mode NORMAL, got %s", snap.TradingMode)
	}

	snap.applyPut([]byte(TradingModeKey()), []byte("CANCEL_ONLY"))
	if snap.TradingMode != TradingModeCancelOnly {
		t.Fatalf("expected CANCEL_ONLY, got %s", snap.TradingMode)
	}

	metaBytes, _ := json.Marshal(MarketMeta{Symbol: "BTC-USDT", ShardID: "shard-0", Status: "ACTIVE"})
	snap.applyPut([]byte(MarketMetaKey("BTC-USDT")), metaBytes)

	routeBytes, _ := json.Marshal(ShardRoute{
		ShardID:   "shard-0",
		PrimaryID: "core-0a",
		Endpoint:  "127.0.0.1:41001",
		Epoch:     7,
		State:     ShardStateActive,
	})
	snap.applyPut([]byte(ShardRouteKey("shard-0")), routeBytes)

	svcBytes, _ := json.Marshal(ServiceInfo{
		Role:       "gateway",
		InstanceID: "gw-1",
		Endpoint:   "127.0.0.1:3002",
	})
	snap.applyPut([]byte(ServiceKey("gateway", "gw-1")), svcBytes)

	rc := &RouteCache{}
	rc.snapshot.Store(snap)

	route, ok := rc.LookupMarketRoute("BTC-USDT")
	if !ok {
		t.Fatal("expected BTC-USDT route to resolve")
	}
	if route.Epoch != 7 || route.Endpoint != "127.0.0.1:41001" {
		t.Fatalf("unexpected route: %+v", route)
	}
	if svcs := rc.ListServices("gateway"); len(svcs) != 1 || svcs[0].InstanceID != "gw-1" {
		t.Fatalf("unexpected gateway services: %+v", svcs)
	}

	snap2 := snap.clone()
	snap2.applyDelete([]byte(ShardRouteKey("shard-0")))
	snap2.applyDelete([]byte(ServiceKey("gateway", "gw-1")))
	snap2.applyDelete([]byte(TradingModeKey()))
	rc.snapshot.Store(snap2)

	if _, ok := rc.LookupMarketRoute("BTC-USDT"); ok {
		t.Fatal("expected shard-0 route to be deleted")
	}
	if len(rc.ListServices("gateway")) != 0 {
		t.Fatal("expected gateway service to be deleted")
	}
	if rc.TradingMode() != TradingModeNormal {
		t.Fatalf("expected NORMAL after delete, got %s", rc.TradingMode())
	}
}

func TestControlPlaneIntegration(t *testing.T) {
	rawEndpoints := strings.TrimSpace(os.Getenv("ETCD_TEST_ENDPOINTS"))
	if rawEndpoints == "" {
		t.Skip("set ETCD_TEST_ENDPOINTS to run live 5-node etcd integration test")
	}

	cfg := Config{
		Endpoints:   strings.Split(rawEndpoints, ","),
		DialTimeout: 3 * time.Second,
	}
	cli, err := NewClient(cfg)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer cli.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	if err := cli.Healthy(ctx); err != nil {
		t.Fatalf("Healthy: %v", err)
	}

	rc := NewRouteCache(cli)
	if err := rc.Start(ctx); err != nil {
		t.Fatalf("RouteCache.Start: %v", err)
	}
	defer rc.Close()

	// 1. Service registration & deregistration
	reg := NewServiceRegistry(cli)
	handle, err := reg.Register(ctx, ServiceInfo{
		Role:       "gateway",
		InstanceID: "gw-test-1",
		Endpoint:   "127.0.0.1:13002",
	}, 5)
	if err != nil {
		t.Fatalf("Register: %v", err)
	}

	waitUntil(t, 3*time.Second, func() bool {
		for _, s := range rc.ListServices("gateway") {
			if s.InstanceID == "gw-test-1" {
				return true
			}
		}
		return false
	})

	if err := handle.Deregister(ctx); err != nil {
		t.Fatalf("Deregister: %v", err)
	}

	// 2. Shard election & monotonic Epoch across failover
	shardID := "shard-test-btc"
	elector := NewShardElector(cli)
	lead1, err := elector.Campaign(ctx, shardID, "node-a", "127.0.0.1:41001", 5)
	if err != nil {
		t.Fatalf("Campaign node-a: %v", err)
	}
	epoch1 := lead1.Epoch()
	if epoch1 == 0 {
		t.Fatal("expected non-zero epoch")
	}

	waitUntil(t, 3*time.Second, func() bool {
		r, ok := rc.LookupShard(shardID)
		return ok && r.PrimaryID == "node-a" && r.Epoch == epoch1
	})

	if err := lead1.Resign(ctx); err != nil {
		t.Fatalf("Resign node-a: %v", err)
	}

	lead2, err := elector.Campaign(ctx, shardID, "node-b", "127.0.0.1:41002", 5)
	if err != nil {
		t.Fatalf("Campaign node-b: %v", err)
	}
	defer func() { _ = lead2.Resign(context.Background()) }()

	if lead2.Epoch() <= epoch1 {
		t.Fatalf("expected strictly monotonic epoch: epoch1=%d, epoch2=%d", epoch1, lead2.Epoch())
	}

	waitUntil(t, 3*time.Second, func() bool {
		r, ok := rc.LookupShard(shardID)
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
