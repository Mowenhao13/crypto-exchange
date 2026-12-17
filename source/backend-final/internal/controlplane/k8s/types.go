package k8s

import (
	"fmt"
	"strings"
)

// ShardConfig is static infrastructure metadata supplied by K3s.
//
// K3s owns orchestration and stable pod addressing only. It does not own
// shard leadership, fencing epochs, routing state, or trading switches. Those
// mutable business-control-plane values come from the etcd ControlPlane.
type ShardConfig struct {
	ShardID         string   `json:"shard_id"`
	HeadlessService string   `json:"headless_service"`
	Namespace       string   `json:"namespace,omitempty"`
	RPCPort         int      `json:"rpc_port"`
	ReplPort        int      `json:"repl_port"`
	MarketPort      int      `json:"market_port,omitempty"`
	Replicas        int      `json:"replicas"`
	PodPrefix       string   `json:"pod_prefix"`
	StaticEndpoints []string `json:"static_endpoints,omitempty"` // optional local/non-DNS overrides
}

// InfrastructureConfig is the JSON payload stored in the K3s ConfigMap.
// It must remain low-frequency and contain no business control state.
type InfrastructureConfig struct {
	Shards map[string]ShardConfig `json:"shards"`
}

// PodRPCEndpoint resolves the direct TCP endpoint for podName in shard.
// If StaticEndpoints is configured (e.g. local multi-process testing), it uses podIndex lookup.
func (s ShardConfig) PodRPCEndpoint(podName string) string {
	return s.resolveEndpoint(podName, s.RPCPort)
}

// PodReplEndpoint resolves the direct WAL replication endpoint for podName in shard.
func (s ShardConfig) PodReplEndpoint(podName string) string {
	return s.resolveEndpoint(podName, s.ReplPort)
}

// PodMarketEndpoint resolves the public market-event stream endpoint for podName.
func (s ShardConfig) PodMarketEndpoint(podName string) string {
	return s.resolveEndpoint(podName, s.MarketPort)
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
