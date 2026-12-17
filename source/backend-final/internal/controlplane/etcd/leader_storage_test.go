package etcd

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

// TestCampaignWritesSingleLeaseBoundLeaderState verifies the authoritative
// control-plane record is one JSON value, not a leader/route/epoch key trio.
func TestCampaignWritesSingleLeaseBoundLeaderState(t *testing.T) {
	endpoints := strings.TrimSpace(os.Getenv("ETCD_TEST_ENDPOINTS"))
	if endpoints == "" {
		t.Skip("set ETCD_TEST_ENDPOINTS to run live etcd leader-storage test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	client, err := NewClient(Config{Endpoints: strings.Split(endpoints, ","), DialTimeout: 3 * time.Second})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer client.Close()

	shardID := fmt.Sprintf("shard-storage-%d", time.Now().UnixNano())
	elector := NewShardElector(client)
	lead, err := elector.Campaign(ctx, shardID, "node-a", "10.0.0.1:41001", "10.0.0.1:42001", 5)
	if err != nil {
		t.Fatalf("Campaign: %v", err)
	}
	defer func() { _ = lead.Resign() }()

	resp, err := client.raw.Get(ctx, ShardLeaderKey(shardID))
	if err != nil {
		t.Fatalf("Get leader state: %v", err)
	}
	if len(resp.Kvs) != 1 {
		t.Fatalf("expected exactly one authoritative leader record, got %d", len(resp.Kvs))
	}
	if resp.Kvs[0].Lease == 0 {
		t.Fatal("expected leader state to be bound to the election lease")
	}

	for _, legacySuffix := range []string{"/route", "/epoch"} {
		legacy := ShardsPrefix() + strings.TrimSpace(shardID) + legacySuffix
		legacyResp, err := client.raw.Get(ctx, legacy)
		if err != nil {
			t.Fatalf("Get %s: %v", legacy, err)
		}
		if len(legacyResp.Kvs) != 0 {
			t.Fatalf("legacy key %s must not exist", legacy)
		}
	}
}
