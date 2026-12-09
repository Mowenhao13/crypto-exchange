package sharded

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
)

const (
	metaVersion          = 1
	defaultShardLimit    = 32
	strategyHash         = "fnv64a-v1"
	strategyPartition    = "partition-plan-v1"
	defaultMetaFilename  = "shards.meta"
	environmentShardName = "EXCHANGE_PERSISTENCE_SHARDS"
	environmentPlanName  = "EXCHANGE_PARTITION_PLAN"
)

type Config struct {
	Count    int
	PlanPath string
}

type Meta struct {
	Version    int    `json:"version"`
	Count      int    `json:"count"`
	Strategy   string `json:"strategy"`
	PlanSHA256 string `json:"plan_sha256,omitempty"`
}

type Routes struct {
	Count int
	Meta  Meta

	byMarket map[string]int
}

type staticPlan struct {
	Partitions []struct {
		ID     int `json:"id"`
		Stocks []struct {
			Market string `json:"market"`
		} `json:"stocks"`
	} `json:"partitions"`
}

func ConfigFromEnv() (Config, error) {
	count := min(runtime.GOMAXPROCS(0), defaultShardLimit)
	if value := strings.TrimSpace(os.Getenv(environmentShardName)); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil || parsed <= 0 {
			return Config{}, fmt.Errorf("%s must be a positive integer", environmentShardName)
		}
		count = parsed
	}
	return Config{
		Count:    count,
		PlanPath: strings.TrimSpace(os.Getenv(environmentPlanName)),
	}, nil
}

func Open(dataDir string, markets []string) (Routes, error) {
	config, err := ConfigFromEnv()
	if err != nil {
		return Routes{}, err
	}
	if len(markets) == 0 {
		return Routes{}, fmt.Errorf("sharded: markets must not be empty")
	}
	if config.Count > len(markets) {
		config.Count = len(markets)
	}

	meta := Meta{
		Version:  metaVersion,
		Count:    config.Count,
		Strategy: strategyHash,
	}
	byMarket := make(map[string]int, len(markets))
	for _, market := range markets {
		byMarket[market] = hashShard(market, config.Count)
	}
	if config.PlanPath != "" {
		planRoutes, digest, err := loadPlan(config.PlanPath, config.Count)
		if err != nil {
			return Routes{}, err
		}
		for market := range byMarket {
			if shard, ok := planRoutes[market]; ok {
				byMarket[market] = shard
			}
		}
		meta.Strategy = strategyPartition
		meta.PlanSHA256 = digest
	}

	metaPath := filepath.Join(dataDir, "outbox", defaultMetaFilename)
	existing, err := readMeta(metaPath)
	switch {
	case err == nil:
		if existing != meta {
			return Routes{}, fmt.Errorf(
				"sharded: persistence routing changed existing=%+v requested=%+v",
				existing,
				meta,
			)
		}
	case !os.IsNotExist(err):
		return Routes{}, err
	default:
		if err := writeMeta(metaPath, meta); err != nil {
			return Routes{}, err
		}
	}
	return Routes{Count: config.Count, Meta: meta, byMarket: byMarket}, nil
}

func (r Routes) Shard(market string) (int, bool) {
	shard, ok := r.byMarket[market]
	return shard, ok
}

func Scope(index int) string {
	return fmt.Sprintf("shard-%02d", index)
}

func hashShard(market string, count int) int {
	hash := fnv.New64a()
	_, _ = hash.Write([]byte(market))
	return int(hash.Sum64() % uint64(count))
}

func loadPlan(path string, count int) (map[string]int, string, error) {
	contents, err := os.ReadFile(path)
	if err != nil {
		return nil, "", fmt.Errorf("sharded: read partition plan: %w", err)
	}
	var plan staticPlan
	if err := json.Unmarshal(contents, &plan); err != nil {
		return nil, "", fmt.Errorf("sharded: decode partition plan: %w", err)
	}
	routes := make(map[string]int)
	for _, partition := range plan.Partitions {
		if partition.ID < 0 {
			return nil, "", fmt.Errorf("sharded: invalid partition id %d", partition.ID)
		}
		shard := partition.ID % count
		for _, stock := range partition.Stocks {
			if stock.Market == "" {
				continue
			}
			routes[stock.Market] = shard
		}
	}
	sum := sha256.Sum256(contents)
	return routes, hex.EncodeToString(sum[:]), nil
}

func readMeta(path string) (Meta, error) {
	contents, err := os.ReadFile(path)
	if err != nil {
		return Meta{}, err
	}
	var meta Meta
	if err := json.Unmarshal(contents, &meta); err != nil {
		return Meta{}, fmt.Errorf("sharded: decode metadata: %w", err)
	}
	if meta.Version != metaVersion || meta.Count <= 0 ||
		(meta.Strategy != strategyHash && meta.Strategy != strategyPartition) {
		return Meta{}, fmt.Errorf("sharded: invalid metadata %+v", meta)
	}
	return meta, nil
}

func writeMeta(path string, meta Meta) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return fmt.Errorf("sharded: create metadata directory: %w", err)
	}
	contents, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return fmt.Errorf("sharded: encode metadata: %w", err)
	}
	contents = append(contents, '\n')
	tempPath := path + ".tmp"
	file, err := os.OpenFile(tempPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("sharded: create metadata: %w", err)
	}
	if _, err := file.Write(contents); err != nil {
		_ = file.Close()
		return fmt.Errorf("sharded: write metadata: %w", err)
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return fmt.Errorf("sharded: sync metadata: %w", err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("sharded: close metadata: %w", err)
	}
	if err := os.Rename(tempPath, path); err != nil {
		return fmt.Errorf("sharded: publish metadata: %w", err)
	}
	return nil
}
