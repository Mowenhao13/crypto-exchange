package etcd

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// RouteSnapshot is an immutable point-in-time view of control-plane routing and metadata.
// Hot-path readers access it lock-free via atomic.Pointer without making etcd RPCs.
type RouteSnapshot struct {
	TradingMode TradingMode
	Shards      map[string]ShardRoute
	Markets     map[string]MarketMeta
	Services    map[string]map[string]ServiceInfo
	Revision    int64
}

func emptySnapshot() *RouteSnapshot {
	return &RouteSnapshot{
		TradingMode: TradingModeNormal,
		Shards:      make(map[string]ShardRoute),
		Markets:     make(map[string]MarketMeta),
		Services:    make(map[string]map[string]ServiceInfo),
	}
}

func (s *RouteSnapshot) clone() *RouteSnapshot {
	next := emptySnapshot()
	next.TradingMode = s.TradingMode
	next.Revision = s.Revision
	for k, v := range s.Shards {
		next.Shards[k] = v
	}
	for k, v := range s.Markets {
		next.Markets[k] = v
	}
	for role, insts := range s.Services {
		copied := make(map[string]ServiceInfo, len(insts))
		for id, info := range insts {
			copied[id] = info
		}
		next.Services[role] = copied
	}
	return next
}

func (s *RouteSnapshot) applyPut(key, val []byte) {
	k := string(key)
	switch {
	case k == TradingModeKey():
		mode := TradingMode(strings.TrimSpace(string(val)))
		if mode == TradingModeNormal || mode == TradingModeCancelOnly || mode == TradingModeHalted {
			s.TradingMode = mode
		}
	case strings.HasPrefix(k, MarketMetaPrefix()) && strings.HasSuffix(k, "/meta"):
		var meta MarketMeta
		if err := json.Unmarshal(val, &meta); err == nil && meta.Symbol != "" {
			s.Markets[meta.Symbol] = meta
		}
	case strings.HasPrefix(k, ShardsPrefix()) && strings.HasSuffix(k, "/route"):
		var route ShardRoute
		if err := json.Unmarshal(val, &route); err == nil && route.ShardID != "" {
			s.Shards[route.ShardID] = route
		}
	case strings.HasPrefix(k, ServicesPrefix()):
		rest := strings.TrimPrefix(k, ServicesPrefix())
		parts := strings.SplitN(rest, "/", 2)
		if len(parts) == 2 && parts[0] != "" && parts[1] != "" {
			var info ServiceInfo
			if err := json.Unmarshal(val, &info); err == nil {
				if s.Services[parts[0]] == nil {
					s.Services[parts[0]] = make(map[string]ServiceInfo)
				}
				s.Services[parts[0]][parts[1]] = info
			}
		}
	}
}

func (s *RouteSnapshot) applyDelete(key []byte) {
	k := string(key)
	switch {
	case k == TradingModeKey():
		s.TradingMode = TradingModeNormal
	case strings.HasPrefix(k, MarketMetaPrefix()) && strings.HasSuffix(k, "/meta"):
		symbol := strings.TrimSuffix(strings.TrimPrefix(k, MarketMetaPrefix()), "/meta")
		delete(s.Markets, symbol)
	case strings.HasPrefix(k, ShardsPrefix()) && strings.HasSuffix(k, "/route"):
		shardID := strings.TrimSuffix(strings.TrimPrefix(k, ShardsPrefix()), "/route")
		delete(s.Shards, shardID)
	case strings.HasPrefix(k, ServicesPrefix()):
		rest := strings.TrimPrefix(k, ServicesPrefix())
		parts := strings.SplitN(rest, "/", 2)
		if len(parts) == 2 && s.Services[parts[0]] != nil {
			delete(s.Services[parts[0]], parts[1])
		}
	}
}

// RouteCache maintains an asynchronously updated, lock-free local cache of /exchange/v1/.
type RouteCache struct {
	client   *Client
	snapshot atomic.Pointer[RouteSnapshot]
	cancel   context.CancelFunc
	wg       sync.WaitGroup
}

func NewRouteCache(client *Client) *RouteCache {
	rc := &RouteCache{client: client}
	rc.snapshot.Store(emptySnapshot())
	return rc
}

// Start performs the initial control-plane snapshot load and launches the background Watch loop.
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
		snap.applyPut(kv.Key, kv.Value)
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
			cur := rc.snapshot.Load().clone()
			for _, ev := range resp.Events {
				switch ev.Type {
				case mvccpb.PUT:
					cur.applyPut(ev.Kv.Key, ev.Kv.Value)
				case mvccpb.DELETE:
					cur.applyDelete(ev.Kv.Key)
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

// Snapshot returns the current immutable routing snapshot (lock-free).
func (rc *RouteCache) Snapshot() *RouteSnapshot {
	return rc.snapshot.Load()
}

// LookupShard returns the current primary route for shardID from local memory (zero RPC).
func (rc *RouteCache) LookupShard(shardID string) (ShardRoute, bool) {
	r, ok := rc.snapshot.Load().Shards[shardID]
	return r, ok
}

// LookupMarket returns the static market metadata for symbol from local memory (zero RPC).
func (rc *RouteCache) LookupMarket(symbol string) (MarketMeta, bool) {
	m, ok := rc.snapshot.Load().Markets[symbol]
	return m, ok
}

// LookupMarketRoute resolves symbol -> MarketMeta -> ShardRoute from local memory (zero RPC).
func (rc *RouteCache) LookupMarketRoute(symbol string) (ShardRoute, bool) {
	snap := rc.snapshot.Load()
	meta, ok := snap.Markets[symbol]
	if !ok {
		return ShardRoute{}, false
	}
	route, ok := snap.Shards[meta.ShardID]
	return route, ok
}

// TradingMode returns the current cluster trading mode from local memory (zero RPC).
func (rc *RouteCache) TradingMode() TradingMode {
	return rc.snapshot.Load().TradingMode
}

// ListServices returns registered instances for a role from local memory (zero RPC).
func (rc *RouteCache) ListServices(role string) []ServiceInfo {
	insts := rc.snapshot.Load().Services[role]
	if len(insts) == 0 {
		return nil
	}
	out := make([]ServiceInfo, 0, len(insts))
	for _, info := range insts {
		out = append(out, info)
	}
	return out
}
