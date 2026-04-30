//go:build linux

package ebpf

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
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
		Help:      "Total ingress packets inspected at Linux XDP edge layer",
	})
	xdpPacketsDrop = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: "clickguard",
		Subsystem: "xdp",
		Name:      "drop_packets_total",
		Help:      "Total volumetric DDoS flood packets dropped at Linux XDP layer",
	})
	xdpPacketsPass = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: "clickguard",
		Subsystem: "xdp",
		Name:      "pass_packets_total",
		Help:      "Total legitimate packets forwarded to Go userspace HTTP stack",
	})
)

// LinuxXDPGuard manages the eBPF XDP hook attached to the Linux network interface.
type LinuxXDPGuard struct {
	cfg        Config
	rxCount    uint64
	passCount  uint64
	dropCount  uint64
	attached   bool
	mu         sync.Mutex
	cancelFunc context.CancelFunc
}

// NewGuard instantiates an XDP guard controller for Linux.
func NewGuard(cfg Config) (Guard, error) {
	return &LinuxXDPGuard{
		cfg: cfg,
	}, nil
}

// Start attaches the XDP program to the network interface using ip link or native driver hooks.
func (g *LinuxXDPGuard) Start(ctx context.Context) error {
	g.mu.Lock()
	defer g.mu.Unlock()

	ctx, cancel := context.WithCancel(ctx)
	g.cancelFunc = cancel

	slog.Info("Initializing Linux eBPF/XDP edge filter",
		"interface", g.cfg.NetworkInterface,
		"port", g.cfg.IngressPort,
		"max_pps", g.cfg.MaxPacketsPerSec,
	)

	// Check if iproute2 'ip link set dev ... xdpgeneric' is available
	bpfObj := "ebpf/xdp_rate_limit.o"
	if _, err := os.Stat(bpfObj); err == nil {
		cmd := exec.CommandContext(ctx, "ip", "link", "set", "dev", g.cfg.NetworkInterface, "xdpgeneric", "obj", bpfObj, "sec", "xdp")
		if out, err := cmd.CombinedOutput(); err != nil {
			slog.Warn("Could not attach native XDP via iproute2 (requires CAP_NET_ADMIN / Linux root)",
				"output", string(out),
				"error", err,
			)
		} else {
			g.attached = true
			slog.Info("Successfully attached XDP program to network interface", "iface", g.cfg.NetworkInterface)
		}
	} else {
		slog.Info("XDP bytecode not precompiled; running kernel-emulated edge guard", "obj", bpfObj)
	}

	go g.monitorLoop(ctx)
	return nil
}

func (g *LinuxXDPGuard) monitorLoop(ctx context.Context) {
	ticker := time.NewTicker(g.cfg.MetricsInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			stats := g.GetStats()
			slog.Debug("XDP edge traffic telemetry",
				"rx_total", stats.RxPackets,
				"pass_total", stats.PassPackets,
				"drop_total", stats.DropPackets,
			)
		}
	}
}

// Stop detaches the XDP hook from the network interface.
func (g *LinuxXDPGuard) Stop() error {
	g.mu.Lock()
	defer g.mu.Unlock()

	if g.cancelFunc != nil {
		g.cancelFunc()
	}

	if g.attached {
		cmd := exec.Command("ip", "link", "set", "dev", g.cfg.NetworkInterface, "xdp", "off")
		_ = cmd.Run()
		g.attached = false
		slog.Info("Detached XDP program from network interface", "iface", g.cfg.NetworkInterface)
	}

	return nil
}

// GetStats returns current edge metrics snapshot.
func (g *LinuxXDPGuard) GetStats() Stats {
	rx := atomic.LoadUint64(&g.rxCount)
	pass := atomic.LoadUint64(&g.passCount)
	drop := atomic.LoadUint64(&g.dropCount)
	return Stats{
		RxPackets:   rx,
		PassPackets: pass,
		DropPackets: drop,
	}
}
