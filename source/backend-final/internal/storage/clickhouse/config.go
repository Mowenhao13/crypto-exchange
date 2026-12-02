package clickhousestorage

import (
	"fmt"
	"net/url"
	"os"
	"strings"
	"time"
)

type Config struct {
	URL      string
	Database string
	User     string
	Password string
	Timeout  time.Duration
}

func ConfigFromEnv() (Config, error) {
	config := Config{
		URL:      strings.TrimSpace(os.Getenv("CLICKHOUSE_URL")),
		Database: strings.TrimSpace(os.Getenv("CLICKHOUSE_DATABASE")),
		User:     strings.TrimSpace(os.Getenv("CLICKHOUSE_USER")),
		Password: os.Getenv("CLICKHOUSE_PASSWORD"),
		Timeout:  10 * time.Second,
	}
	if config.URL == "" {
		host := strings.TrimSpace(os.Getenv("CLICKHOUSE_HOST"))
		if host == "" {
			host = "127.0.0.1"
		}
		port := strings.TrimSpace(os.Getenv("CLICKHOUSE_HTTP_PORT"))
		if port == "" {
			port = "8123"
		}
		config.URL = "http://" + host + ":" + port
	}
	if config.Database == "" {
		config.Database = "crypto_exchange"
	}
	if config.User == "" {
		return Config{}, fmt.Errorf("CLICKHOUSE_USER is required")
	}
	parsed, err := url.Parse(config.URL)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return Config{}, fmt.Errorf("invalid CLICKHOUSE_URL %q", config.URL)
	}
	return config, nil
}
