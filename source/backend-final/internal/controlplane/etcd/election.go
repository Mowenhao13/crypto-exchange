package etcd

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/controlplane"
)

const defaultElectionTTLSeconds = 10

// Leadership represents an active shard leadership term. Epoch is derived from
// the etcd election key's CreateRevision and is therefore globally ordered by
// etcd without a separate counter key.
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

// ResignWithContext gracefully steps down from shard leadership and closes the lease session.
func (l *Leadership) ResignWithContext(ctx context.Context) error {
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

// ShardElector performs control-plane primary election and Epoch fencing.
type ShardElector struct {
	client *Client
}

func NewShardElector(client *Client) *ShardElector {
	return &ShardElector{client: client}
}

// Campaign blocks until this node wins primary election for shardID or ctx is
// cancelled. A successful campaign writes exactly one authoritative leader
// record containing leader ID, RPC/replication addresses, and Epoch. That key
// is bound to the election lease. Epoch is the election key's CreateRevision.
func (e *ShardElector) Campaign(ctx context.Context, shardID, nodeID, endpoint, replEndpoint string, ttlSeconds int) (*Leadership, error) {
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

	// concurrency.Election.Campaign records the election proposal key's
	// CreateRevision in leaderRev. It is monotonic in etcd's global revision
	// space, so a newly elected primary always has a strictly higher epoch.
	epoch := uint64(election.Rev())
	if epoch == 0 {
		_ = election.Resign(context.Background())
		_ = session.Close()
		return nil, errors.New("controlplane/etcd: election returned zero revision")
	}

	leader := controlplane.ShardLeader{
		ShardID:       shardID,
		PrimaryID:     nodeID,
		Endpoint:      endpoint,
		ReplEndpoint:  replEndpoint,
		Epoch:         epoch,
		State:         controlplane.ShardStateActive,
		UpdatedAt:     time.Now().UTC(),
		LeaseRevision: epoch,
	}
	payload, err := json.Marshal(leader)
	if err != nil {
		_ = election.Resign(context.Background())
		_ = session.Close()
		return nil, err
	}

	// The authoritative snapshot is a single lease-bound key. Readers never
	// consume the election proposal keys, so they cannot observe a torn
	// leader/route/epoch tuple. Use Txn to atomically verify our election key
	// still exists before publishing the leader snapshot.
	// gofail: var beforeLeaderTxnCommit struct{}
	// gofail: var leaderTxnCommitErr string
	// if leaderTxnCommitErr != "" {
	// 	_ = election.Resign(context.Background())
	// 	_ = session.Close()
	// 	return nil, errors.New(leaderTxnCommitErr)
	// }
	leaderKey := ShardLeaderKey(shardID)
	txnResp, err := e.client.raw.Txn(ctx).
		If(clientv3.Compare(clientv3.ModRevision(election.Key()), ">", 0)).
		Then(clientv3.OpPut(leaderKey, string(payload), clientv3.WithLease(session.Lease()))).
		Commit()
	// gofail: var afterLeaderTxnCommit struct{}
	if err != nil {
		_ = election.Resign(context.Background())
		_ = session.Close()
		return nil, err
	}
	if !txnResp.Succeeded {
		_ = election.Resign(context.Background())
		_ = session.Close()
		return nil, errors.New("controlplane/etcd: election key lost before publishing leader snapshot")
	}

	return &Leadership{
		shardID:  shardID,
		epoch:    epoch,
		session:  session,
		election: election,
	}, nil
}

// Resign implements controlplane.Leadership.
func (l *Leadership) Resign() error {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	return l.ResignWithContext(ctx)
}
