package ebpf

import (
	"context"
	"time"
)

// Config defines network and rate-limiting parameters for XDP edge ingestion.
type Config struct {
	NetworkInterface string        `json:"network_interface"`
	IngressPort      int           `json:"ingress_port"`
	MaxPacketsPerSec int           `json:"max_packets_per_sec"`
	BurstCapacity    int           `json:"burst_capacity"`
	MetricsInterval  time.Duration `json:"metrics_interval"`
}

// DefaultConfig provides recommended wire-speed filtering settings.
func DefaultConfig() Config {
	return Config{
		NetworkInterface: "eth0",
		IngressPort:      8080,
		MaxPacketsPerSec: 10000,
		BurstCapacity:    10000,
		MetricsInterval:  2 * time.Second,
	}
}

// Stats holds snapshot counters from kernel or user-space token buckets.
type Stats struct {
	RxPackets   uint64  `json:"rx_packets"`
	PassPackets uint64  `json:"pass_packets"`
	DropPackets uint64  `json:"drop_packets"`
	DropRatePPS float64 `json:"drop_rate_pps"`
}

// Guard is the high-performance packet rate-limiting controller interface.
type Guard interface {
	Start(ctx context.Context) error
	Stop() error
	GetStats() Stats
}
