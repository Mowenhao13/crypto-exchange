package etcd

import (
	"fmt"
	"strings"
	"time"
)

const (
	// KeyPrefix is the root namespace for all control-plane keys in etcd.
	// Data-plane traffic (orders, WAL, balances, L2 snapshots) MUST NEVER enter this namespace.
	KeyPrefix = "/exchange/v1"
)

type TradingMode string

const (
	TradingModeNormal     TradingMode = "NORMAL"
	TradingModeCancelOnly TradingMode = "CANCEL_ONLY"
	TradingModeHalted     TradingMode = "HALTED"
)

type ShardState string

const (
	ShardStateActive    ShardState = "ACTIVE"
	ShardStateDraining  ShardState = "DRAINING"
	ShardStateMigrating ShardState = "MIGRATING"
)

type ShardRoute struct {
	ShardID      string     `json:"shard_id"`
	PrimaryID    string     `json:"primary_id"`
	Endpoint     string     `json:"endpoint"`
	ReplEndpoint string     `json:"repl_endpoint,omitempty"`
	Epoch        uint64     `json:"epoch"`
	State        ShardState `json:"state"`
	UpdatedAt    time.Time  `json:"updated_at"`
}

type MarketMeta struct {
	Symbol   string `json:"symbol"`
	ShardID  string `json:"shard_id"`
	TickSize string `json:"tick_size,omitempty"`
	LotSize  string `json:"lot_size,omitempty"`
	Status   string `json:"status,omitempty"`
}

type ServiceInfo struct {
	Role       string            `json:"role"`
	InstanceID string            `json:"instance_id"`
	Endpoint   string            `json:"endpoint"`
	Version    string            `json:"version,omitempty"`
	StartedAt  time.Time         `json:"started_at"`
	Metadata   map[string]string `json:"metadata,omitempty"`
}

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

func ShardRouteKey(shardID string) string {
	return fmt.Sprintf("%s/shards/%s/route", KeyPrefix, strings.TrimSpace(shardID))
}

func ShardEpochKey(shardID string) string {
	return fmt.Sprintf("%s/shards/%s/epoch", KeyPrefix, strings.TrimSpace(shardID))
}

func ServicesPrefix() string {
	return KeyPrefix + "/services/"
}

func ServiceKey(role, instanceID string) string {
	return fmt.Sprintf("%s/services/%s/%s", KeyPrefix, strings.TrimSpace(role), strings.TrimSpace(instanceID))
}
