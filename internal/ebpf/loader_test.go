package ebpf_test

import (
	"context"
	"testing"
	"time"

	"github.com/clickguard/clickguard/internal/ebpf"
)

func TestXDPGuardLifecycle(t *testing.T) {
	cfg := ebpf.DefaultConfig()
	cfg.NetworkInterface = "lo0"
	cfg.MetricsInterval = 10 * time.Millisecond

	guard, err := ebpf.NewGuard(cfg)
	if err != nil {
		t.Fatalf("unexpected error creating guard: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := guard.Start(ctx); err != nil {
		t.Fatalf("unexpected error starting guard: %v", err)
	}

	time.Sleep(30 * time.Millisecond)

	stats := guard.GetStats()
	if stats.RxPackets == 0 && stats.PassPackets == 0 {
		t.Logf("Stats captured: rx=%d pass=%d drop=%d", stats.RxPackets, stats.PassPackets, stats.DropPackets)
	}

	if err := guard.Stop(); err != nil {
		t.Fatalf("unexpected error stopping guard: %v", err)
	}
}
