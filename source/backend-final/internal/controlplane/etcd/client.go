package etcd

import (
	"context"
	"errors"
	"os"
	"strings"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

const (
	defaultDialTimeout = 3 * time.Second
)

// Config configures a control-plane etcd client.
type Config struct {
	Endpoints   []string
	DialTimeout time.Duration
	Username    string
	Password    string
}

// ConfigFromEnv loads etcd client configuration from environment variables.
// ETCD_ENDPOINTS accepts a comma-separated list of endpoints.
func ConfigFromEnv() Config {
	raw := strings.TrimSpace(os.Getenv("ETCD_ENDPOINTS"))
	var endpoints []string
	if raw != "" {
		for _, part := range strings.Split(raw, ",") {
			if trimmed := strings.TrimSpace(part); trimmed != "" {
				endpoints = append(endpoints, trimmed)
			}
		}
	}
	if len(endpoints) == 0 {
		endpoints = []string{
			"127.0.0.1:23791",
			"127.0.0.1:23792",
			"127.0.0.1:23793",
			"127.0.0.1:23794",
			"127.0.0.1:23795",
		}
	}

	dialTimeout := defaultDialTimeout
	if d := strings.TrimSpace(os.Getenv("ETCD_DIAL_TIMEOUT")); d != "" {
		if parsed, err := time.ParseDuration(d); err == nil && parsed > 0 {
			dialTimeout = parsed
		}
	}

	return Config{
		Endpoints:   endpoints,
		DialTimeout: dialTimeout,
		Username:    strings.TrimSpace(os.Getenv("ETCD_USERNAME")),
		Password:    os.Getenv("ETCD_PASSWORD"),
	}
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
