package k8s

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func TestConfigStoreFileHotReloadAndCoreDNSResolution(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.json")

	initial := ControlPlaneConfig{
		TradingMode: TradingModeNormal,
		Shards: map[string]ShardConfig{
			"shard-0": {
				ShardID:         "shard-0",
				LeaseName:       "matching-shard-0-leader",
				HeadlessService: "matching-hs",
				Namespace:       "crypto-exchange",
				RPCPort:         41001,
				ReplPort:        42001,
				Replicas:        2,
				PodPrefix:       "matching-s0",
			},
		},
		Markets: map[string]MarketMeta{
			"BTC-USDT": {Symbol: "BTC-USDT", ShardID: "shard-0", Status: "ACTIVE"},
		},
	}
	raw, _ := json.Marshal(initial)
	if err := os.WriteFile(cfgPath, raw, 0o600); err != nil {
		t.Fatalf("write initial config: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cs := NewConfigStore(nil)
	if err := cs.StartFileWatcher(ctx, cfgPath, 50*time.Millisecond); err != nil {
		t.Fatalf("StartFileWatcher: %v", err)
	}
	defer cs.Close()

	sc, ok := cs.LookupMarketShard("BTC-USDT")
	if !ok {
		t.Fatal("expected BTC-USDT shard config")
	}
	if got := sc.PodRPCEndpoint("matching-s0-0"); got != "matching-s0-0.matching-hs.crypto-exchange.svc.cluster.local:41001" {
		t.Fatalf("unexpected CoreDNS endpoint: %s", got)
	}
	if cs.TradingMode() != TradingModeNormal {
		t.Fatalf("expected NORMAL, got %s", cs.TradingMode())
	}

	// Simulate Kubelet ConfigMap atomic file update
	initial.TradingMode = TradingModeHalted
	raw2, _ := json.Marshal(initial)
	if err := os.WriteFile(cfgPath, raw2, 0o600); err != nil {
		t.Fatalf("write updated config: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cs.TradingMode() == TradingModeHalted {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("expected ConfigStore to hot-reload HALTED, got %s", cs.TradingMode())
}

func TestConfigStoreK8sWatchAPI(t *testing.T) {
	client := fake.NewSimpleClientset(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "exchange-control-plane",
			Namespace:       "crypto-exchange",
			ResourceVersion: "1",
		},
		Data: map[string]string{
			"config.json": `{"trading_mode":"CANCEL_ONLY","shards":{},"markets":{}}`,
		},
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cs := NewConfigStore(nil)
	if err := cs.StartK8sWatch(ctx, client, "crypto-exchange", "exchange-control-plane"); err != nil {
		t.Fatalf("StartK8sWatch: %v", err)
	}
	defer cs.Close()

	if cs.TradingMode() != TradingModeCancelOnly {
		t.Fatalf("expected CANCEL_ONLY, got %s", cs.TradingMode())
	}
}

func TestLeaseLeaderElectionAndEpoch(t *testing.T) {
	client := fake.NewSimpleClientset()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var electedEpoch atomic.Uint64
	stopped := make(chan struct{})

	go func() {
		err := RunLeaderElection(ctx, client, LeaseConfig{
			Namespace:     "crypto-exchange",
			LeaseName:     "matching-shard-0-leader",
			Identity:      "matching-s0-0",
			LeaseDuration: 3 * time.Second,
			RenewDeadline: 2 * time.Second,
			RetryPeriod:   200 * time.Millisecond,
		}, func(leadCtx context.Context, epoch uint64) {
			electedEpoch.Store(epoch)
		}, func() {
			close(stopped)
		})
		if err != nil {
			t.Errorf("RunLeaderElection: %v", err)
		}
	}()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if electedEpoch.Load() > 0 {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	if electedEpoch.Load() == 0 {
		t.Fatal("expected node to win fake K8s Lease election")
	}

	holder, epoch, err := LookupLeaseHolder(context.Background(), client, "crypto-exchange", "matching-shard-0-leader")
	if err != nil {
		t.Fatalf("LookupLeaseHolder: %v", err)
	}
	if holder != "matching-s0-0" || epoch != electedEpoch.Load() {
		t.Fatalf("unexpected holder=%s epoch=%d (elected=%d)", holder, epoch, electedEpoch.Load())
	}

	cancel()
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("expected OnStoppedLeading callback after cancel")
	}
}
