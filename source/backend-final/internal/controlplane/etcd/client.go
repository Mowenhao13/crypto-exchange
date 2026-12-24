package etcd

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

const (
	defaultDialTimeout    = 3 * time.Second
	defaultEtcdConfigPath = "/etc/exchange/etcd.json"
)

// Config configures a control-plane etcd client.
type Config struct {
	Endpoints   []string      `json:"endpoints"`
	DialTimeout time.Duration `json:"dial_timeout"`
	Username    string        `json:"username"`
	Password    string        `json:"password"`
}

type fileConfig struct {
	Endpoints   []string `json:"endpoints"`
	DialTimeout string   `json:"dial_timeout"`
	Username    string   `json:"username"`
	Password    string   `json:"password"`
}

// ConfigFromFile loads etcd client configuration from a JSON file.
func ConfigFromFile(path string) (Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, err
	}
	var fc fileConfig
	if err := json.Unmarshal(data, &fc); err != nil {
		return Config{}, err
	}
	var endpoints []string
	for _, ep := range fc.Endpoints {
		if trimmed := strings.TrimSpace(ep); trimmed != "" {
			endpoints = append(endpoints, trimmed)
		}
	}
	if len(endpoints) == 0 {
		return Config{}, errors.New("controlplane/etcd: config file has no endpoints")
	}
	dialTimeout := defaultDialTimeout
	if d := strings.TrimSpace(fc.DialTimeout); d != "" {
		parsed, err := time.ParseDuration(d)
		if err != nil || parsed <= 0 {
			return Config{}, errors.New("controlplane/etcd: invalid dial_timeout in config file")
		}
		dialTimeout = parsed
	}
	return Config{
		Endpoints:   endpoints,
		DialTimeout: dialTimeout,
		Username:    strings.TrimSpace(fc.Username),
		Password:    fc.Password,
	}, nil
}

// ConfigFromEnv loads etcd client configuration from ETCD_CONFIG_FILE (or the
// default config file path if present) and applies environment variable
// overrides (ETCD_ENDPOINTS, ETCD_DIAL_TIMEOUT, ETCD_USERNAME, ETCD_PASSWORD).
func ConfigFromEnv() Config {
	var cfg Config
	configPath := strings.TrimSpace(os.Getenv("ETCD_CONFIG_FILE"))
	if configPath == "" {
		if _, err := os.Stat(defaultEtcdConfigPath); err == nil {
			configPath = defaultEtcdConfigPath
		}
	}
	if configPath != "" {
		if loaded, err := ConfigFromFile(configPath); err == nil {
			cfg = loaded
		}
	}

	raw := strings.TrimSpace(os.Getenv("ETCD_ENDPOINTS"))
	if raw != "" {
		var endpoints []string
		for _, part := range strings.Split(raw, ",") {
			if trimmed := strings.TrimSpace(part); trimmed != "" {
				endpoints = append(endpoints, trimmed)
			}
		}
		if len(endpoints) > 0 {
			cfg.Endpoints = endpoints
		}
	}

	if cfg.DialTimeout <= 0 {
		cfg.DialTimeout = defaultDialTimeout
	}
	if d := strings.TrimSpace(os.Getenv("ETCD_DIAL_TIMEOUT")); d != "" {
		if parsed, err := time.ParseDuration(d); err == nil && parsed > 0 {
			cfg.DialTimeout = parsed
		}
	}

	if u := strings.TrimSpace(os.Getenv("ETCD_USERNAME")); u != "" {
		cfg.Username = u
	}
	if p := os.Getenv("ETCD_PASSWORD"); p != "" {
		cfg.Password = p
	}

	return cfg
}

// Client wraps an etcd v3 client restricted to control-plane operations.
type Client struct {
	raw *clientv3.Client
}

// NewClient dials the configured etcd cluster.
func NewClient(cfg Config) (*Client, error) {
	if len(cfg.Endpoints) == 0 {
		return nil, errors.New("controlplane/etcd: at least one endpoint is required")
	}
	timeout := cfg.DialTimeout
	if timeout <= 0 {
		timeout = defaultDialTimeout
	}
	raw, err := clientv3.New(clientv3.Config{
		Endpoints:   cfg.Endpoints,
		DialTimeout: timeout,
		Username:    cfg.Username,
		Password:    cfg.Password,
	})
	if err != nil {
		return nil, err
	}
	return &Client{raw: raw}, nil
}

// Raw returns the underlying etcd v3 client for control-plane primitives.
func (c *Client) Raw() *clientv3.Client {
	return c.raw
}

// Healthy verifies connectivity to the etcd cluster within ctx.
func (c *Client) Healthy(ctx context.Context) error {
	if c == nil || c.raw == nil {
		return errors.New("controlplane/etcd: nil client")
	}
	_, err := c.raw.Get(ctx, GlobalConfigKey())
	return err
}

// Close closes the underlying etcd client.
func (c *Client) Close() error {
	if c == nil || c.raw == nil {
		return nil
	}
	return c.raw.Close()
}
