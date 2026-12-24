package etcd

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

const defaultServiceTTLSeconds int64 = 10

// LeaseHandle represents an active lease-backed service registration.
type LeaseHandle struct {
	client  *clientv3.Client
	key     string
	leaseID clientv3.LeaseID
	cancel  context.CancelFunc
	lost    chan struct{}
	once    sync.Once
}

// Lost returns a channel closed when the lease keep-alive stops or expires.
func (h *LeaseHandle) Lost() <-chan struct{} {
	return h.lost
}

// Deregister revokes the service lease immediately so peers stop routing to it.
func (h *LeaseHandle) Deregister(ctx context.Context) error {
	if h == nil {
		return nil
	}
	h.cancel()
	if h.client == nil || h.leaseID == 0 {
		return nil
	}
	_, err := h.client.Revoke(ctx, h.leaseID)
	return err
}

// ServiceRegistry registers control-plane and data-plane service instances via etcd leases.
type ServiceRegistry struct {
	client *Client
}

func NewServiceRegistry(client *Client) *ServiceRegistry {
	return &ServiceRegistry{client: client}
}

func (r *ServiceRegistry) Register(ctx context.Context, info ServiceInfo, ttlSeconds int64) (*LeaseHandle, error) {
	if r == nil || r.client == nil || r.client.raw == nil {
		return nil, errors.New("controlplane/etcd: nil client")
	}
	if info.Role == "" || info.InstanceID == "" {
		return nil, errors.New("controlplane/etcd: role and instance_id are required")
	}
	if ttlSeconds <= 0 {
		ttlSeconds = defaultServiceTTLSeconds
	}
	if info.StartedAt.IsZero() {
		info.StartedAt = time.Now().UTC()
	}

	payload, err := json.Marshal(info)
	if err != nil {
		return nil, err
	}

	leaseResp, err := r.client.raw.Grant(ctx, ttlSeconds)
	if err != nil {
		return nil, err
	}

	key := ServiceKey(info.Role, info.InstanceID)
	// gofail: var beforeRegistryTxnCommit struct{}
	// gofail: var registryTxnCommitErr string
	// if registryTxnCommitErr != "" {
	// 	_, _ = r.client.raw.Revoke(context.Background(), leaseResp.ID)
	// 	return nil, errors.New(registryTxnCommitErr)
	// }
	if _, err := r.client.raw.Txn(ctx).
		Then(clientv3.OpPut(key, string(payload), clientv3.WithLease(leaseResp.ID))).
		Commit(); err != nil {
		_, _ = r.client.raw.Revoke(context.Background(), leaseResp.ID)
		return nil, err
	}
	// gofail: var afterRegistryTxnCommit struct{}

	kaCtx, cancel := context.WithCancel(context.Background())
	kaCh, err := r.client.raw.KeepAlive(kaCtx, leaseResp.ID)
	if err != nil {
		cancel()
		_, _ = r.client.raw.Revoke(context.Background(), leaseResp.ID)
		return nil, err
	}

	handle := &LeaseHandle{
		client:  r.client.raw,
		key:     key,
		leaseID: leaseResp.ID,
		cancel:  cancel,
		lost:    make(chan struct{}),
	}

	go func() {
		defer handle.once.Do(func() { close(handle.lost) })
		for range kaCh {
		}
	}()

	return handle, nil
}
