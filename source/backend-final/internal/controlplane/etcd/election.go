package etcd

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
)

const defaultElectionTTLSeconds = 10

// Leadership represents an active shard leadership term with a strictly monotonic Epoch.
type Leadership struct {
	shardID  string
	epoch    uint64
	session  *concurrency.Session
	election *concurrency.Election
}

func (l *Leadership) ShardID() string { return l.shardID }
func (l *Leadership) Epoch() uint64   { return l.epoch }

// Lost returns a channel that is closed when the underlying etcd lease expires.
func (l *Leadership) Lost() <-chan struct{} {
	return l.session.Done()
}

// Resign gracefully steps down from shard leadership and closes the lease session.
func (l *Leadership) Resign(ctx context.Context) error {
	if l == nil {
		return nil
	}
	var firstErr error
	if l.election != nil {
		if err := l.election.Resign(ctx); err != nil {
			firstErr = err
		}
	}
	if l.session != nil {
		if err := l.session.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// ShardElector performs control-plane primary election and monotonic Epoch fencing allocation.
type ShardElector struct {
	client *Client
}

func NewShardElector(client *Client) *ShardElector {
	return &ShardElector{client: client}
}

// Campaign blocks until this node wins primary election for shardID or ctx is cancelled.
// Upon winning, it atomically increments the shard's fencing epoch and publishes the shard route.
func (e *ShardElector) Campaign(ctx context.Context, shardID, nodeID, endpoint string, ttlSeconds int) (*Leadership, error) {
	return e.CampaignWithRepl(ctx, shardID, nodeID, endpoint, "", ttlSeconds)
}

// CampaignWithRepl is like Campaign but also advertises the Primary's WAL replication endpoint.
func (e *ShardElector) CampaignWithRepl(ctx context.Context, shardID, nodeID, endpoint, replEndpoint string, ttlSeconds int) (*Leadership, error) {
	if e == nil || e.client == nil || e.client.raw == nil {
		return nil, errors.New("controlplane/etcd: nil client")
	}
	if shardID == "" || nodeID == "" || endpoint == "" {
		return nil, errors.New("controlplane/etcd: shardID, nodeID, and endpoint are required")
	}
	if ttlSeconds <= 0 {
		ttlSeconds = defaultElectionTTLSeconds
	}

	session, err := concurrency.NewSession(e.client.raw, concurrency.WithTTL(ttlSeconds))
	if err != nil {
		return nil, err
	}

	election := concurrency.NewElection(session, ShardLeaderPrefix(shardID))
	if err := election.Campaign(ctx, nodeID); err != nil {
		_ = session.Close()
		return nil, err
	}

	epoch, err := e.allocateMonotonicEpoch(ctx, shardID)
	if err != nil {
		_ = election.Resign(context.Background())
		_ = session.Close()
		return nil, err
	}

	route := ShardRoute{
		ShardID:      shardID,
		PrimaryID:    nodeID,
		Endpoint:     endpoint,
		ReplEndpoint: replEndpoint,
		Epoch:        epoch,
		State:        ShardStateActive,
		UpdatedAt:    time.Now().UTC(),
	}
	routePayload, err := json.Marshal(route)
	if err != nil {
		_ = election.Resign(context.Background())
		_ = session.Close()
		return nil, err
	}

	if _, err := e.client.raw.Put(ctx, ShardRouteKey(shardID), string(routePayload), clientv3.WithLease(session.Lease())); err != nil {
		_ = election.Resign(context.Background())
		_ = session.Close()
		return nil, err
	}

	return &Leadership{
		shardID:  shardID,
		epoch:    epoch,
		session:  session,
		election: election,
	}, nil
}

func (e *ShardElector) allocateMonotonicEpoch(ctx context.Context, shardID string) (uint64, error) {
	epochKey := ShardEpochKey(shardID)
	for {
		resp, err := e.client.raw.Get(ctx, epochKey)
		if err != nil {
			return 0, err
		}

		var prevEpoch uint64
		var modRev int64
		if len(resp.Kvs) > 0 {
			modRev = resp.Kvs[0].ModRevision
			parsed, parseErr := strconv.ParseUint(string(resp.Kvs[0].Value), 10, 64)
			if parseErr == nil {
				prevEpoch = parsed
			}
		}

		nextEpoch := prevEpoch + 1
		txnResp, err := e.client.raw.Txn(ctx).
			If(clientv3.Compare(clientv3.ModRevision(epochKey), "=", modRev)).
			Then(clientv3.OpPut(epochKey, strconv.FormatUint(nextEpoch, 10))).
			Commit()
		if err != nil {
			return 0, err
		}
		if txnResp.Succeeded {
			return nextEpoch, nil
		}
	}
}
