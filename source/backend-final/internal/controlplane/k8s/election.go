package k8s

import (
	"context"
	"errors"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
)

// LeaseConfig tunes K8s coordination.k8s.io/v1 coarse-grained leader election.
// Defaults (15s/10s/2s) tolerate Tailscale DERP (~68ms) jitter without spurious failovers.
type LeaseConfig struct {
	Namespace     string
	LeaseName     string
	Identity      string
	LeaseDuration time.Duration
	RenewDeadline time.Duration
	RetryPeriod   time.Duration
}

func (c LeaseConfig) normalized() LeaseConfig {
	if c.Namespace == "" {
		c.Namespace = "crypto-exchange"
	}
	if c.LeaseDuration <= 0 {
		c.LeaseDuration = 15 * time.Second
	}
	if c.RenewDeadline <= 0 {
		c.RenewDeadline = 10 * time.Second
	}
	if c.RetryPeriod <= 0 {
		c.RetryPeriod = 2 * time.Second
	}
	return c
}

// RunLeaderElection runs K8s Lease-based leader election until ctx is cancelled or leadership is lost.
// When elected, it reads Lease.Spec.LeaderTransitions to derive a strictly monotonic Epoch for data-plane fencing.
func RunLeaderElection(
	ctx context.Context,
	client kubernetes.Interface,
	cfg LeaseConfig,
	onStarted func(leadCtx context.Context, epoch uint64),
	onStopped func(),
) error {
	cfg = cfg.normalized()
	if client == nil || cfg.LeaseName == "" || cfg.Identity == "" {
		return errors.New("controlplane/k8s: client, lease_name, and identity are required")
	}

	lock := &resourcelock.LeaseLock{
		LeaseMeta: metav1.ObjectMeta{
			Name:      cfg.LeaseName,
			Namespace: cfg.Namespace,
		},
		Client: client.CoordinationV1(),
		LockConfig: resourcelock.ResourceLockConfig{
			Identity: cfg.Identity,
		},
	}

	le, err := leaderelection.NewLeaderElector(leaderelection.LeaderElectionConfig{
		Lock:            lock,
		ReleaseOnCancel: true,
		LeaseDuration:   cfg.LeaseDuration,
		RenewDeadline:   cfg.RenewDeadline,
		RetryPeriod:     cfg.RetryPeriod,
		Callbacks: leaderelection.LeaderCallbacks{
			OnStartedLeading: func(leadCtx context.Context) {
				epoch := readLeaseEpoch(leadCtx, client, cfg.Namespace, cfg.LeaseName)
				if onStarted != nil {
					onStarted(leadCtx, epoch)
				}
			},
			OnStoppedLeading: func() {
				if onStopped != nil {
					onStopped()
				}
			},
		},
	})
	if err != nil {
		return err
	}

	le.Run(ctx)
	return nil
}

func readLeaseEpoch(ctx context.Context, client kubernetes.Interface, namespace, leaseName string) uint64 {
	lease, err := client.CoordinationV1().Leases(namespace).Get(ctx, leaseName, metav1.GetOptions{})
	if err != nil || lease.Spec.LeaseTransitions == nil {
		return 1
	}
	return uint64(*lease.Spec.LeaseTransitions) + 1
}

// LookupLeaseHolder queries the K8s Lease for the current holderIdentity and fencing Epoch.
// Intended for initial discovery and failover recovery, NEVER on the per-order hot path.
func LookupLeaseHolder(ctx context.Context, client kubernetes.Interface, namespace, leaseName string) (holder string, epoch uint64, err error) {
	if namespace == "" {
		namespace = "crypto-exchange"
	}
	lease, err := client.CoordinationV1().Leases(namespace).Get(ctx, leaseName, metav1.GetOptions{})
	if err != nil {
		return "", 0, err
	}
	if lease.Spec.HolderIdentity != nil {
		holder = *lease.Spec.HolderIdentity
	}
	epoch = 1
	if lease.Spec.LeaseTransitions != nil {
		epoch = uint64(*lease.Spec.LeaseTransitions) + 1
	}
	return holder, epoch, nil
}
