package etcd

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/controlplane"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// RouteCache maintains an asynchronously updated, lock-free local cache of
// business control state under /exchange/v1/. Shards are indexed from the
// single authoritative leader key, never from a separate route/epoch pair.
type RouteCache struct {
	client   *Client
	snapshot atomic.Pointer[controlplane.RouteSnapshot]
	cancel   context.CancelFunc
	wg       sync.WaitGroup
}

// NewRouteCache constructs a cache with a safe NORMAL/default snapshot.
func NewRouteCache(client *Client) *RouteCache {
	rc := &RouteCache{client: client}
	rc.snapshot.Store(emptySnapshot())
	return rc
}

func emptySnapshot() *controlplane.RouteSnapshot {
	return &controlplane.RouteSnapshot{
		TradingMode: controlplane.TradingModeNormal,
		Shards:      make(map[string]controlplane.ShardLeader),
		Markets:     make(map[string]controlplane.Market),
	}
}

func cloneSnapshot(s *controlplane.RouteSnapshot) *controlplane.RouteSnapshot {
	next := emptySnapshot()
	next.TradingMode = s.TradingMode
	next.Revision = s.Revision
	for k, v := range s.Shards {
		next.Shards[k] = v
	}
	for k, v := range s.Markets {
		next.Markets[k] = v
	}
	return next
}

func applyPut(s *controlplane.RouteSnapshot, key, val []byte) {
	k := string(key)
	switch {
	case k == TradingModeKey():
		mode := controlplane.TradingMode(strings.TrimSpace(string(val)))
		if mode == controlplane.TradingModeNormal || mode == controlplane.TradingModeCancelOnly || mode == controlplane.TradingModeHalted {
			s.TradingMode = mode
		}
	case strings.HasPrefix(k, MarketMetaPrefix()) && strings.HasSuffix(k, "/meta"):
		var meta controlplane.Market
		if err := json.Unmarshal(val, &meta); err == nil && meta.Symbol != "" {
			s.Markets[meta.Symbol] = meta
		}
	case strings.HasPrefix(k, ShardsPrefix()) && strings.HasSuffix(k, "/state"):
		var leader controlplane.ShardLeader
		if err := json.Unmarshal(val, &leader); err == nil && leader.ShardID != "" {
			s.Shards[leader.ShardID] = leader
		}
	}
}

func applyDelete(s *controlplane.RouteSnapshot, key []byte) {
	k := string(key)
	switch {
	case k == TradingModeKey():
		s.TradingMode = controlplane.TradingModeNormal
	case strings.HasPrefix(k, MarketMetaPrefix()) && strings.HasSuffix(k, "/meta"):
		symbol := strings.TrimSuffix(strings.TrimPrefix(k, MarketMetaPrefix()), "/meta")
		delete(s.Markets, symbol)
	case strings.HasPrefix(k, ShardsPrefix()) && strings.HasSuffix(k, "/state"):
		shardID := strings.TrimSuffix(strings.TrimPrefix(k, ShardsPrefix()), "/state")
		delete(s.Shards, shardID)
	}
}

// Start performs the initial snapshot load and launches the background Watch loop.
func (rc *RouteCache) Start(ctx context.Context) error {
	if rc == nil || rc.client == nil || rc.client.raw == nil {
		return errors.New("controlplane/etcd: nil client")
	}
	rev, err := rc.reload(ctx)
	if err != nil {
		return err
	}

	watchCtx, cancel := context.WithCancel(ctx)
	rc.cancel = cancel
	rc.wg.Add(1)
	go func() {
		defer rc.wg.Done()
		rc.watchLoop(watchCtx, rev+1)
	}()
	return nil
}

// Close stops the Watch loop.
func (rc *RouteCache) Close() {
	if rc.cancel != nil {
		rc.cancel()
	}
	rc.wg.Wait()
}

func (rc *RouteCache) reload(ctx context.Context) (int64, error) {
	resp, err := rc.client.raw.Get(ctx, KeyPrefix+"/", clientv3.WithPrefix())
	if err != nil {
		return 0, err
	}
	snap := emptySnapshot()
	snap.Revision = resp.Header.Revision
	for _, kv := range resp.Kvs {
		applyPut(snap, kv.Key, kv.Value)
	}
	rc.snapshot.Store(snap)
	return resp.Header.Revision, nil
}

func (rc *RouteCache) watchLoop(ctx context.Context, nextRev int64) {
	for {
		if ctx.Err() != nil {
			return
		}
		wch := rc.client.raw.Watch(ctx, KeyPrefix+"/", clientv3.WithPrefix(), clientv3.WithRev(nextRev))
		for resp := range wch {
			if resp.Canceled {
				if resp.CompactRevision > 0 || resp.Err() != nil {
					if rev, err := rc.reload(ctx); err == nil {
						nextRev = rev + 1
					}
				}
				break
			}
			if len(resp.Events) == 0 {
				continue
			}
			cur := cloneSnapshot(rc.snapshot.Load())
			for _, ev := range resp.Events {
				switch ev.Type {
				case mvccpb.PUT:
					applyPut(cur, ev.Kv.Key, ev.Kv.Value)
				case mvccpb.DELETE:
					applyDelete(cur, ev.Kv.Key)
				}
			}
			cur.Revision = resp.Header.Revision
			rc.snapshot.Store(cur)
			nextRev = resp.Header.Revision + 1
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// Snapshot returns the current immutable control snapshot.
func (rc *RouteCache) Snapshot() *controlplane.RouteSnapshot {
	return rc.snapshot.Load()
}

// LookupShard returns the current authoritative leader record for shardID.
func (rc *RouteCache) LookupShard(shardID string) (controlplane.ShardLeader, bool) {
	r, ok := rc.snapshot.Load().Shards[shardID]
	return r, ok
}

// LookupMarket returns static market metadata for symbol.
func (rc *RouteCache) LookupMarket(symbol string) (controlplane.Market, bool) {
	m, ok := rc.snapshot.Load().Markets[symbol]
	return m, ok
}

// LookupMarketRoute resolves symbol -> Market -> authoritative ShardLeader.
func (rc *RouteCache) LookupMarketRoute(symbol string) (controlplane.ShardLeader, bool) {
	snap := rc.snapshot.Load()
	meta, ok := snap.Markets[symbol]
	if !ok {
		return controlplane.ShardLeader{}, false
	}
	route, ok := snap.Shards[meta.ShardID]
	return route, ok
}

// TradingMode returns the current cluster trading mode.
func (rc *RouteCache) TradingMode() controlplane.TradingMode {
	return rc.snapshot.Load().TradingMode
}

var _ controlplane.ControlPlane = (*ControlPlane)(nil)
