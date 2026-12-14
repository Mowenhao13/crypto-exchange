package k8s

import (
	"fmt"
	"strings"
)

type TradingMode string

const (
	TradingModeNormal     TradingMode = "NORMAL"
	TradingModeCancelOnly TradingMode = "CANCEL_ONLY"
	TradingModeHalted     TradingMode = "HALTED"
)

// ShardConfig defines a shard's StatefulSet / Headless Service routing metadata.
// Pods are addressed deterministically via CoreDNS: <pod-name>.<headless-svc>.<ns>.svc.cluster.local:<port>.
type ShardConfig struct {
	ShardID         string   `json:"shard_id"`
	LeaseName       string   `json:"lease_name"`
	HeadlessService string   `json:"headless_service"`
	Namespace       string   `json:"namespace,omitempty"`
	RPCPort         int      `json:"rpc_port"`
	ReplPort        int      `json:"repl_port"`
	Replicas        int      `json:"replicas"`
	PodPrefix       string   `json:"pod_prefix"`
	StaticEndpoints []string `json:"static_endpoints,omitempty"` // optional local/non-DNS overrides
}

// MarketMeta maps a trading symbol to its owning shard.
type MarketMeta struct {
	Symbol   string `json:"symbol"`
	ShardID  string `json:"shard_id"`
	TickSize string `json:"tick_size,omitempty"`
	LotSize  string `json:"lot_size,omitempty"`
	Status   string `json:"status,omitempty"`
}

// ControlPlaneConfig is the JSON payload stored in the K8s ConfigMap
// (mounted as a file by Kubelet or watched via K8s Watch API).
type ControlPlaneConfig struct {
	TradingMode TradingMode            `json:"trading_mode"`
	Shards      map[string]ShardConfig `json:"shards"`
	Markets     map[string]MarketMeta  `json:"markets"`
}

// PodRPCEndpoint resolves the direct TCP/gRPC endpoint for podName in shard.
// If StaticEndpoints is configured (e.g. local multi-process testing), it uses podIndex lookup.
func (s ShardConfig) PodRPCEndpoint(podName string) string {
	return s.resolveEndpoint(podName, s.RPCPort)
}

// PodReplEndpoint resolves the direct WAL replication endpoint for podName in shard.
func (s ShardConfig) PodReplEndpoint(podName string) string {
	return s.resolveEndpoint(podName, s.ReplPort)
}

func (s ShardConfig) resolveEndpoint(podName string, port int) string {
	if len(s.StaticEndpoints) > 0 && s.PodPrefix != "" && strings.HasPrefix(podName, s.PodPrefix+"-") {
		idxStr := strings.TrimPrefix(podName, s.PodPrefix+"-")
		var idx int
		if _, err := fmt.Sscanf(idxStr, "%d", &idx); err == nil && idx >= 0 && idx < len(s.StaticEndpoints) {
			return s.StaticEndpoints[idx]
		}
	}
	if s.HeadlessService == "" || podName == "" || port <= 0 {
		return ""
	}
	if s.Namespace != "" {
		return fmt.Sprintf("%s.%s.%s.svc.cluster.local:%d", podName, s.HeadlessService, s.Namespace, port)
	}
	return fmt.Sprintf("%s.%s:%d", podName, s.HeadlessService, port)
}

// CandidatePodNames returns the deterministic StatefulSet pod names (e.g. matching-s0-0, matching-s0-1).
func (s ShardConfig) CandidatePodNames() []string {
	n := s.Replicas
	if n <= 0 {
		n = 2
	}
	out := make([]string, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, fmt.Sprintf("%s-%d", s.PodPrefix, i))
	}
	return out
}
