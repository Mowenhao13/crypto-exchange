package ws

import "time"

// EvictPolicy defines how a bounded per-connection queue behaves when full.
type EvictPolicy uint8

const (
	// PolicyHardEvict disconnects immediately on the first full queue. Use for
	// lossless delta streams such as order-book updates.
	PolicyHardEvict EvictPolicy = iota
	// PolicyConflateLatest replaces the pending newest frame. Use for snapshots
	// and ticker streams where stale values may be discarded.
	PolicyConflateLatest
	// PolicyHighWaterEvict emits a high-water mark notification and disconnects
	// only when the queue is completely full.
	PolicyHighWaterEvict
)

// PolicyConfig configures one logical stream.
type PolicyConfig struct {
	Policy        EvictPolicy
	QueueSize     int
	HighWatermark float64
	WriteWait     time.Duration
	PingInterval  time.Duration
	PongWait      time.Duration
	CloseWait     time.Duration
}

func (c PolicyConfig) normalized() PolicyConfig {
	if c.QueueSize <= 0 {
		switch c.Policy {
		case PolicyConflateLatest:
			c.QueueSize = 1
		case PolicyHighWaterEvict:
			c.QueueSize = 1024
		default:
			c.QueueSize = 256
		}
	}
	if c.HighWatermark <= 0 || c.HighWatermark >= 1 {
		c.HighWatermark = 0.75
	}
	if c.WriteWait <= 0 {
		c.WriteWait = 2 * time.Second
	}
	if c.PingInterval <= 0 {
		c.PingInterval = 30 * time.Second
	}
	if c.PongWait <= 0 {
		c.PongWait = 60 * time.Second
	}
	if c.CloseWait <= 0 {
		c.CloseWait = 500 * time.Millisecond
	}
	return c
}
