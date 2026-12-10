package durable

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/persistence/wal"
)

func EnabledFromEnv() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv("EXCHANGE_ACCOUNT_DURABLE_ENABLED"))) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

func ConfigFromEnv(projection account.Store, directory string) (Config, error) {
	config := Config{
		Directory:  directory,
		Projection: projection,
	}
	var err error
	if config.QueueDepth, err = envPositiveInt(
		"EXCHANGE_ACCOUNT_DURABLE_QUEUE_DEPTH",
		defaultAccountQueueDepth,
	); err != nil {
		return Config{}, err
	}
	if config.MaxBatchSize, err = envPositiveInt(
		"EXCHANGE_ACCOUNT_DURABLE_BATCH_SIZE",
		defaultAccountMaxBatchSize,
	); err != nil {
		return Config{}, err
	}
	if config.MaxBatchDelay, err = envPositiveDuration(
		"EXCHANGE_ACCOUNT_DURABLE_BATCH_DELAY",
		defaultAccountMaxBatchDelay,
	); err != nil {
		return Config{}, err
	}
	if config.SnapshotInterval, err = envPositiveDuration(
		"EXCHANGE_ACCOUNT_SNAPSHOT_INTERVAL",
		defaultAccountSnapshotInterval,
	); err != nil {
		return Config{}, err
	}
	if config.ProjectionCursorInterval, err = envPositiveDuration(
		"EXCHANGE_ACCOUNT_PROJECTION_CURSOR_INTERVAL",
		defaultAccountProjectionCursorEvery,
	); err != nil {
		return Config{}, err
	}
	if config.ProjectionBatchSize, err = envPositiveInt(
		"EXCHANGE_ACCOUNT_PROJECTION_BATCH_SIZE",
		defaultAccountProjectionBatchSize,
	); err != nil {
		return Config{}, err
	}
	if config.HistoryLimit, err = envPositiveInt(
		"EXCHANGE_ACCOUNT_HISTORY_LIMIT",
		defaultAccountHistoryLimit,
	); err != nil {
		return Config{}, err
	}
	if config.MaxProjectionLag, err = envPositiveUint64(
		"EXCHANGE_ACCOUNT_PROJECTION_MAX_LAG",
		defaultAccountProjectionLag,
	); err != nil {
		return Config{}, err
	}
	if config.ProjectionLowWatermark, err = envPositiveUint64(
		"EXCHANGE_ACCOUNT_PROJECTION_LOW_WATERMARK",
		defaultAccountProjectionLowWatermark,
	); err != nil {
		return Config{}, err
	}
	if config.ProjectionDrainTimeout, err = envPositiveDuration(
		"EXCHANGE_ACCOUNT_PROJECTION_DRAIN_TIMEOUT",
		defaultAccountProjectionDrain,
	); err != nil {
		return Config{}, err
	}
	if config.SnapshotProjectionTimeout, err = envPositiveDuration(
		"EXCHANGE_ACCOUNT_SNAPSHOT_PROJECTION_TIMEOUT",
		defaultAccountProjectionDrain,
	); err != nil {
		return Config{}, err
	}
	if config.WALAppendTimeout, err = envPositiveDuration(
		"EXCHANGE_ACCOUNT_WAL_APPEND_TIMEOUT",
		defaultAccountWALAppendTimeout,
	); err != nil {
		return Config{}, err
	}
	if config.RejectProjectionOverload, err = envBool(
		"EXCHANGE_ACCOUNT_PROJECTION_REJECT_OVERLOAD",
		false,
	); err != nil {
		return Config{}, err
	}
	if config.CompactBalanceProjection, err = envBool(
		"EXCHANGE_ACCOUNT_COMPACT_BALANCE_PROJECTION",
		false,
	); err != nil {
		return Config{}, err
	}
	if config.BalanceProjectionInterval, err = envPositiveDuration(
		"EXCHANGE_ACCOUNT_BALANCE_PROJECTION_INTERVAL",
		defaultAccountBalanceProjectionEvery,
	); err != nil {
		return Config{}, err
	}
	segmentBytes, err := envPositiveInt64(
		"EXCHANGE_ACCOUNT_WAL_SEGMENT_BYTES",
		wal.DefaultMaxSegmentBytes,
	)
	if err != nil {
		return Config{}, err
	}
	config.WALOptions.MaxSegmentBytes = segmentBytes
	return normalizeConfig(config), nil
}

func envPositiveInt(name string, fallback int) (int, error) {
	value := strings.TrimSpace(os.Getenv(name))
	if value == "" {
		return fallback, nil
	}
	parsed, err := strconv.Atoi(value)
	if err != nil || parsed <= 0 {
		return 0, fmt.Errorf("%s must be a positive integer", name)
	}
	return parsed, nil
}

func envPositiveInt64(name string, fallback int64) (int64, error) {
	value := strings.TrimSpace(os.Getenv(name))
	if value == "" {
		return fallback, nil
	}
	parsed, err := strconv.ParseInt(value, 10, 64)
	if err != nil || parsed <= 0 {
		return 0, fmt.Errorf("%s must be a positive integer", name)
	}
	return parsed, nil
}

func envPositiveUint64(name string, fallback uint64) (uint64, error) {
	value := strings.TrimSpace(os.Getenv(name))
	if value == "" {
		return fallback, nil
	}
	parsed, err := strconv.ParseUint(value, 10, 64)
	if err != nil || parsed == 0 {
		return 0, fmt.Errorf("%s must be a positive integer", name)
	}
	return parsed, nil
}

func envPositiveDuration(name string, fallback time.Duration) (time.Duration, error) {
	value := strings.TrimSpace(os.Getenv(name))
	if value == "" {
		return fallback, nil
	}
	parsed, err := time.ParseDuration(value)
	if err != nil || parsed <= 0 {
		return 0, fmt.Errorf("%s must be a positive duration", name)
	}
	return parsed, nil
}

func envBool(name string, fallback bool) (bool, error) {
	value := strings.TrimSpace(os.Getenv(name))
	if value == "" {
		return fallback, nil
	}
	parsed, err := strconv.ParseBool(value)
	if err != nil {
		return false, fmt.Errorf("%s must be a boolean", name)
	}
	return parsed, nil
}
