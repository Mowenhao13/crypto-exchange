package k8s

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestInfrastructureStoreFileHotReloadAndCoreDNSResolution(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.json")

	initial := InfrastructureConfig{
		Shards: map[string]ShardConfig{
			"shard-0": {
				ShardID:         "shard-0",
				HeadlessService: "matching-hs",
				Namespace:       "crypto-exchange",
				RPCPort:         41001,
				ReplPort:        42001,
				Replicas:        2,
				PodPrefix:       "matching-s0",
			},
		},
	}
	raw, _ := json.Marshal(initial)
	if err := os.WriteFile(cfgPath, raw, 0o600); err != nil {
		t.Fatalf("write initial config: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cs := NewInfrastructureStore(nil)
	if err := cs.StartFileWatcher(ctx, cfgPath, 50*time.Millisecond); err != nil {
		t.Fatalf("StartFileWatcher: %v", err)
	}
	defer cs.Close()

	sc, ok := cs.LookupShard("shard-0")
	if !ok {
		t.Fatal("expected shard-0 infrastructure config")
	}
	if got := sc.PodRPCEndpoint("matching-s0-0"); got != "matching-s0-0.matching-hs.crypto-exchange.svc.cluster.local:41001" {
		t.Fatalf("unexpected CoreDNS endpoint: %s", got)
	}

	initial.Shards["shard-0"] = ShardConfig{
		ShardID:         "shard-0",
		HeadlessService: "matching-v2-hs",
		Namespace:       "crypto-exchange",
		RPCPort:         41001,
		ReplPort:        42001,
		Replicas:        2,
		PodPrefix:       "matching-s0",
	}
	raw2, _ := json.Marshal(initial)
	if err := os.WriteFile(cfgPath, raw2, 0o600); err != nil {
		t.Fatalf("write updated config: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		sc, ok = cs.LookupShard("shard-0")
		if ok && sc.HeadlessService == "matching-v2-hs" {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatal("expected infrastructure store to hot-reload Headless Service")
}
