package kafka

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	defaultTradeTopic       = "trade-events"
	defaultClickHouseGroup  = "trade-events-clickhouse-v1"
	defaultMySQLGroup       = "trade-events-mysql-v1"
	defaultClickHouseDLQ    = "trade-events.clickhouse.dlq"
	defaultMySQLDLQ         = "trade-events.mysql.dlq"
	defaultLagWarn          = int64(1_000)
	defaultLagCritical      = int64(10_000)
	defaultLagPollInterval  = 5 * time.Second
	defaultConsumerMaxBytes = 1 << 20
	defaultConsumerBatch    = 1_000
	defaultConsumerWait     = 500 * time.Millisecond
	defaultConsumerRetries  = 10
	defaultRetryBackoff     = 250 * time.Millisecond
)

type Config struct {
	Brokers              []string
	TradeTopic           string
	ClickHouseGroup      string
	MySQLGroup           string
	ClickHouseDLQ        string
	MySQLDLQ             string
	LagWarn              int64
	LagCritical          int64
	LagPollInterval      time.Duration
	ConsumerMaxBytes     int
	ConsumerBatchSize    int
	ConsumerBatchWait    time.Duration
	ConsumerMaxRetries   int
	ConsumerRetryBackoff time.Duration
}

func ConfigFromEnv() (Config, error) {
	brokers := splitList(os.Getenv("KAFKA_BROKERS"))
	if len(brokers) == 0 {
		return Config{}, fmt.Errorf("KAFKA_BROKERS is required")
	}

	config := Config{
		Brokers:              brokers,
		TradeTopic:           envOrDefault("KAFKA_TRADE_TOPIC", defaultTradeTopic),
		ClickHouseGroup:      envOrDefault("KAFKA_CLICKHOUSE_GROUP", defaultClickHouseGroup),
		MySQLGroup:           envOrDefault("KAFKA_MYSQL_GROUP", defaultMySQLGroup),
		ClickHouseDLQ:        envOrDefault("KAFKA_CLICKHOUSE_DLQ", defaultClickHouseDLQ),
		MySQLDLQ:             envOrDefault("KAFKA_MYSQL_DLQ", defaultMySQLDLQ),
		LagPollInterval:      defaultLagPollInterval,
		ConsumerMaxBytes:     defaultConsumerMaxBytes,
		ConsumerBatchSize:    defaultConsumerBatch,
		ConsumerBatchWait:    defaultConsumerWait,
		ConsumerMaxRetries:   defaultConsumerRetries,
		ConsumerRetryBackoff: defaultRetryBackoff,
	}

	var err error
	if config.LagWarn, err = int64Env("KAFKA_LAG_WARN", defaultLagWarn); err != nil {
		return Config{}, err
	}
	if config.LagCritical, err = int64Env("KAFKA_LAG_CRITICAL", defaultLagCritical); err != nil {
		return Config{}, err
	}
	if config.LagPollInterval, err = durationEnv("KAFKA_LAG_POLL_INTERVAL", defaultLagPollInterval); err != nil {
		return Config{}, err
	}
	if config.ConsumerMaxBytes, err = intEnv("KAFKA_CONSUMER_MAX_BYTES", defaultConsumerMaxBytes); err != nil {
		return Config{}, err
	}
	if config.ConsumerBatchSize, err = intEnv("KAFKA_CONSUMER_BATCH_SIZE", defaultConsumerBatch); err != nil {
		return Config{}, err
	}
	if config.ConsumerBatchWait, err = durationEnv("KAFKA_CONSUMER_BATCH_WAIT", defaultConsumerWait); err != nil {
		return Config{}, err
	}
	if config.ConsumerMaxRetries, err = intEnv("KAFKA_CONSUMER_MAX_RETRIES", defaultConsumerRetries); err != nil {
		return Config{}, err
	}
	if config.ConsumerRetryBackoff, err = durationEnv(
		"KAFKA_CONSUMER_RETRY_BACKOFF",
		defaultRetryBackoff,
	); err != nil {
		return Config{}, err
	}

	if config.LagWarn < 0 || config.LagCritical <= config.LagWarn {
		return Config{}, fmt.Errorf("KAFKA_LAG_CRITICAL must be greater than KAFKA_LAG_WARN")
	}
	if config.LagPollInterval <= 0 || config.ConsumerBatchWait <= 0 {
		return Config{}, fmt.Errorf("Kafka poll and batch durations must be positive")
	}
	if config.ConsumerMaxBytes < 1 ||
		config.ConsumerBatchSize < 1 ||
		config.ConsumerMaxRetries < 0 ||
		config.ConsumerRetryBackoff < 0 {
		return Config{}, fmt.Errorf("invalid Kafka consumer limits")
	}
	return config, nil
}

func splitList(value string) []string {
	parts := strings.Split(value, ",")
	result := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			result = append(result, part)
		}
	}
	return result
}

func envOrDefault(name, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(name)); value != "" {
		return value
	}
	return fallback
}

func int64Env(name string, fallback int64) (int64, error) {
	value := strings.TrimSpace(os.Getenv(name))
	if value == "" {
		return fallback, nil
	}
	parsed, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse %s: %w", name, err)
	}
	return parsed, nil
}

func intEnv(name string, fallback int) (int, error) {
	value := strings.TrimSpace(os.Getenv(name))
	if value == "" {
		return fallback, nil
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		return 0, fmt.Errorf("parse %s: %w", name, err)
	}
	return parsed, nil
}

func durationEnv(name string, fallback time.Duration) (time.Duration, error) {
	value := strings.TrimSpace(os.Getenv(name))
	if value == "" {
		return fallback, nil
	}
	parsed, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("parse %s: %w", name, err)
	}
	return parsed, nil
}
