package sharded

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestOpenPersistsStableHashRoutes(t *testing.T) {
	t.Setenv(environmentShardName, "4")
	dataDir := t.TempDir()
	markets := []string{"AAPL-USDT", "MSFT-USDT", "NVDA-USDT", "TSLA-USDT"}
	routes, err := Open(dataDir, markets)
	if err != nil {
		t.Fatal(err)
	}
	for _, market := range markets {
		first, ok := routes.Shard(market)
		if !ok {
			t.Fatalf("missing route for %s", market)
		}
		reopened, err := Open(dataDir, markets)
		if err != nil {
			t.Fatal(err)
		}
		second, _ := reopened.Shard(market)
		if first != second {
			t.Fatalf("%s route changed %d -> %d", market, first, second)
		}
	}
}

func TestOpenUsesStaticPartitionPlan(t *testing.T) {
	t.Setenv(environmentShardName, "4")
	planPath := filepath.Join(t.TempDir(), "plan.json")
	plan := map[string]any{
		"partitions": []any{
			map[string]any{
				"id": 2,
				"stocks": []any{
					map[string]any{"market": "AAPL-USDT"},
				},
			},
		},
	}
	contents, err := json.Marshal(plan)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(planPath, contents, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(environmentPlanName, planPath)
	routes, err := Open(t.TempDir(), []string{
		"AAPL-USDT",
		"MSFT-USDT",
		"NVDA-USDT",
		"TSLA-USDT",
	})
	if err != nil {
		t.Fatal(err)
	}
	if shard, _ := routes.Shard("AAPL-USDT"); shard != 2 {
		t.Fatalf("AAPL shard=%d want=2", shard)
	}
	if routes.Meta.Strategy != strategyPartition || routes.Meta.PlanSHA256 == "" {
		t.Fatalf("unexpected metadata: %+v", routes.Meta)
	}
}

func TestOpenRejectsShardCountChange(t *testing.T) {
	dataDir := t.TempDir()
	markets := []string{"AAPL-USDT", "MSFT-USDT", "NVDA-USDT", "TSLA-USDT"}
	t.Setenv(environmentShardName, "4")
	if _, err := Open(dataDir, markets); err != nil {
		t.Fatal(err)
	}
	t.Setenv(environmentShardName, "2")
	if _, err := Open(dataDir, markets); err == nil {
		t.Fatal("expected shard count mismatch")
	}
}
