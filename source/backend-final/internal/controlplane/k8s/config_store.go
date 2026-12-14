package k8s

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"os"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
)

// ConfigStore holds an immutable ControlPlaneConfig snapshot updated asynchronously
// from either a Kubelet-mounted ConfigMap file or the K8s ConfigMap Watch API.
// Hot-path readers access it lock-free via atomic.Pointer (zero K8s API RPCs).
type ConfigStore struct {
	snap   atomic.Pointer[ControlPlaneConfig]
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func NewConfigStore(initial *ControlPlaneConfig) *ConfigStore {
	cs := &ConfigStore{}
	if initial == nil {
		initial = &ControlPlaneConfig{
			TradingMode: TradingModeNormal,
			Shards:      make(map[string]ShardConfig),
			Markets:     make(map[string]MarketMeta),
		}
	}
	cs.snap.Store(normalizeConfig(initial))
	return cs
}

func normalizeConfig(cfg *ControlPlaneConfig) *ControlPlaneConfig {
	out := &ControlPlaneConfig{
		TradingMode: cfg.TradingMode,
		Shards:      make(map[string]ShardConfig, len(cfg.Shards)),
		Markets:     make(map[string]MarketMeta, len(cfg.Markets)),
	}
	if out.TradingMode != TradingModeCancelOnly && out.TradingMode != TradingModeHalted {
		out.TradingMode = TradingModeNormal
	}
	for k, v := range cfg.Shards {
		out.Shards[k] = v
	}
	for k, v := range cfg.Markets {
		out.Markets[k] = v
	}
	return out
}

// StartFileWatcher loads path immediately and polls for Kubelet ConfigMap symlink updates.
func (cs *ConfigStore) StartFileWatcher(ctx context.Context, path string, interval time.Duration) error {
	if interval <= 0 {
		interval = time.Second
	}
	sum, err := cs.loadFile(path)
	if err != nil {
		return err
	}

	wCtx, cancel := context.WithCancel(ctx)
	cs.cancel = cancel
	cs.wg.Add(1)
	go func() {
		defer cs.wg.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		lastSum := sum
		for {
			select {
			case <-wCtx.Done():
				return
			case <-ticker.C:
				raw, err := os.ReadFile(path)
				if err != nil {
					continue
				}
				curSum := sha256.Sum256(raw)
				if curSum == lastSum {
					continue
				}
				var parsed ControlPlaneConfig
				if err := json.Unmarshal(raw, &parsed); err == nil {
					cs.snap.Store(normalizeConfig(&parsed))
					lastSum = curSum
				}
			}
		}
	}()
	return nil
}

func (cs *ConfigStore) loadFile(path string) ([32]byte, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return [32]byte{}, err
	}
	var parsed ControlPlaneConfig
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return [32]byte{}, err
	}
	cs.snap.Store(normalizeConfig(&parsed))
	return sha256.Sum256(raw), nil
}

// StartK8sWatch loads the named ConfigMap (key "config.json") and watches for updates via K8s Watch API.
func (cs *ConfigStore) StartK8sWatch(ctx context.Context, client kubernetes.Interface, namespace, name string) error {
	cm, err := client.CoreV1().ConfigMaps(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	cs.applyConfigMap(cm)

	wCtx, cancel := context.WithCancel(ctx)
	cs.cancel = cancel
	cs.wg.Add(1)
	go func() {
		defer cs.wg.Done()
		rev := cm.ResourceVersion
		for {
			if wCtx.Err() != nil {
				return
			}
			w, err := client.CoreV1().ConfigMaps(namespace).Watch(wCtx, metav1.ListOptions{
				FieldSelector:   "metadata.name=" + name,
				ResourceVersion: rev,
			})
			if err != nil {
				select {
				case <-wCtx.Done():
					return
				case <-time.After(time.Second):
					continue
				}
			}
			for ev := range w.ResultChan() {
				if ev.Type == watch.Added || ev.Type == watch.Modified {
					if updated, ok := ev.Object.(*corev1.ConfigMap); ok {
						cs.applyConfigMap(updated)
						rev = updated.ResourceVersion
					}
				}
			}
			w.Stop()
		}
	}()
	return nil
}

func (cs *ConfigStore) applyConfigMap(cm *corev1.ConfigMap) {
	if cm == nil || cm.Data == nil {
		return
	}
	raw, ok := cm.Data["config.json"]
	if !ok {
		return
	}
	var parsed ControlPlaneConfig
	if err := json.Unmarshal([]byte(raw), &parsed); err == nil {
		cs.snap.Store(normalizeConfig(&parsed))
	}
}

func (cs *ConfigStore) Close() {
	if cs.cancel != nil {
		cs.cancel()
	}
	cs.wg.Wait()
}

// Snapshot returns the current immutable configuration snapshot (lock-free).
func (cs *ConfigStore) Snapshot() *ControlPlaneConfig {
	return cs.snap.Load()
}

// TradingMode returns the current cluster trading mode (lock-free).
func (cs *ConfigStore) TradingMode() TradingMode {
	return cs.snap.Load().TradingMode
}

// LookupShard returns ShardConfig for shardID (lock-free).
func (cs *ConfigStore) LookupShard(shardID string) (ShardConfig, bool) {
	sc, ok := cs.snap.Load().Shards[shardID]
	return sc, ok
}

// LookupMarketShard resolves symbol -> MarketMeta -> ShardConfig (lock-free).
func (cs *ConfigStore) LookupMarketShard(symbol string) (ShardConfig, bool) {
	snap := cs.snap.Load()
	meta, ok := snap.Markets[symbol]
	if !ok {
		return ShardConfig{}, false
	}
	sc, ok := snap.Shards[meta.ShardID]
	return sc, ok
}
