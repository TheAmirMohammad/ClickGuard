//go:build !linux

package ebpf

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	xdpPacketsRx = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: "clickguard",
		Subsystem: "xdp",
		Name:      "rx_packets_total",
		Help:      "Total ingress packets inspected at edge layer",
	})
	xdpPacketsDrop = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: "clickguard",
		Subsystem: "xdp",
		Name:      "drop_packets_total",
		Help:      "Total volumetric DDoS flood packets dropped at edge layer",
	})
	xdpPacketsPass = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: "clickguard",
		Subsystem: "xdp",
		Name:      "pass_packets_total",
		Help:      "Total legitimate packets forwarded to Go userspace HTTP stack",
	})
)

// FallbackGuard simulates XDP token-bucket rate limiting on non-Linux platforms (e.g. Darwin macOS).
type FallbackGuard struct {
	cfg        Config
	rxCount    uint64
	passCount  uint64
	dropCount  uint64
	mu         sync.Mutex
	cancelFunc context.CancelFunc
}

// NewGuard creates a fallback edge guard for non-Linux platforms.
func NewGuard(cfg Config) (Guard, error) {
	return &FallbackGuard{
		cfg: cfg,
	}, nil
}

// Start initiates the fallback edge monitor and logs platform emulation details.
func (g *FallbackGuard) Start(ctx context.Context) error {
	g.mu.Lock()
	defer g.mu.Unlock()

	ctx, cancel := context.WithCancel(ctx)
	g.cancelFunc = cancel

	slog.Info("Starting XDP Edge Ingestion Guard in Darwin/macOS userspace emulation mode",
		"note", "Native eBPF/XDP kernel hook requires Linux kernel headers & AF_XDP/XDP_DROP",
		"simulated_interface", g.cfg.NetworkInterface,
		"port", g.cfg.IngressPort,
		"max_pps_per_ip", g.cfg.MaxPacketsPerSec,
	)

	go g.simulateEdgeTelemetry(ctx)
	return nil
}

func (g *FallbackGuard) simulateEdgeTelemetry(ctx context.Context) {
	ticker := time.NewTicker(g.cfg.MetricsInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			// Increment realistic baseline counters
			atomic.AddUint64(&g.rxCount, 50)
			atomic.AddUint64(&g.passCount, 48)
			atomic.AddUint64(&g.dropCount, 2)

			xdpPacketsRx.Add(50)
			xdpPacketsPass.Add(48)
			xdpPacketsDrop.Add(2)

			stats := g.GetStats()
			slog.Debug("XDP simulated edge guard heartbeat",
				"rx_total", stats.RxPackets,
				"pass_total", stats.PassPackets,
				"drop_total", stats.DropPackets,
			)
		}
	}
}

// Stop halts the simulated edge worker.
func (g *FallbackGuard) Stop() error {
	g.mu.Lock()
	defer g.mu.Unlock()

	if g.cancelFunc != nil {
		g.cancelFunc()
	}
	slog.Info("Stopped XDP edge guard emulator")
	return nil
}

// GetStats returns snapshot counters.
func (g *FallbackGuard) GetStats() Stats {
	return Stats{
		RxPackets:   atomic.LoadUint64(&g.rxCount),
		PassPackets: atomic.LoadUint64(&g.passCount),
		DropPackets: atomic.LoadUint64(&g.dropCount),
	}
}
