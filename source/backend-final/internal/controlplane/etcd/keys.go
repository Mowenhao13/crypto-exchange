package etcd

import (
	"fmt"
	"strings"
	"time"
)

const (
	// KeyPrefix is the root namespace for business control-plane state in etcd.
	// Orders, WAL records, balances, and L2 snapshots MUST NEVER enter this namespace.
	KeyPrefix = "/exchange/v1"
)

func TradingModeKey() string {
	return KeyPrefix + "/cluster/flags/trading-mode"
}

func GlobalConfigKey() string {
	return KeyPrefix + "/cluster/config/global"
}

func MarketMetaPrefix() string {
	return KeyPrefix + "/markets/"
}

func MarketMetaKey(symbol string) string {
	return MarketMetaPrefix() + strings.TrimSpace(symbol) + "/meta"
}

func ShardsPrefix() string {
	return KeyPrefix + "/shards/"
}

func ShardLeaderPrefix(shardID string) string {
	return fmt.Sprintf("%s/shards/%s/leader", KeyPrefix, strings.TrimSpace(shardID))
}

// ShardLeaderKey stores the single authoritative ShardLeader record.
// There intentionally is no separate route or epoch key.
func ShardLeaderKey(shardID string) string {
	return fmt.Sprintf("%s/shards/%s/state", KeyPrefix, strings.TrimSpace(shardID))
}

func ServicesPrefix() string {
	return KeyPrefix + "/services/"
}

func ServiceKey(role, instanceID string) string {
	return fmt.Sprintf("%s/services/%s/%s", KeyPrefix, strings.TrimSpace(role), strings.TrimSpace(instanceID))
}

// ServiceInfo is a lease-backed service registration payload.
type ServiceInfo struct {
	Role       string            `json:"role"`
	InstanceID string            `json:"instance_id"`
	Endpoint   string            `json:"endpoint"`
	Version    string            `json:"version,omitempty"`
	StartedAt  time.Time         `json:"started_at"`
	Metadata   map[string]string `json:"metadata,omitempty"`
}
