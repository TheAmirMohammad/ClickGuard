package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/clickguard/clickguard/internal/ebpf"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func main() {
	iface := flag.String("iface", "eth0", "Network interface to attach XDP edge rate-limiter")
	port := flag.Int("port", 8080, "ClickGuard HTTP ingress port to filter")
	maxPPS := flag.Int("max-pps", 10000, "Maximum packets per second allowed per source IP")
	metricsPort := flag.Int("metrics-port", 9091, "Prometheus metrics HTTP port")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	slog.Info("Starting ClickGuard XDP Edge Ingestion Daemon",
		"iface", *iface,
		"target_port", *port,
		"max_pps_per_ip", *maxPPS,
	)

	cfg := ebpf.DefaultConfig()
	cfg.NetworkInterface = *iface
	cfg.IngressPort = *port
	cfg.MaxPacketsPerSec = *maxPPS

	guard, err := ebpf.NewGuard(cfg)
	if err != nil {
		slog.Error("Failed to initialize XDP guard", "error", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := guard.Start(ctx); err != nil {
		slog.Error("Failed to start XDP edge guard", "error", err)
		os.Exit(1)
	}

	// Expose Prometheus metrics endpoint
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		stats := guard.GetStats()
		fmt.Fprintf(w, `{"status":"ok","rx_packets":%d,"drop_packets":%d,"pass_packets":%d}`,
			stats.RxPackets, stats.DropPackets, stats.PassPackets)
	})

	server := &http.Server{
		Addr:    fmt.Sprintf(":%d", *metricsPort),
		Handler: mux,
	}

	go func() {
		slog.Info("XDP telemetry server listening", "addr", server.Addr)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("Metrics server failed", "error", err)
		}
	}()

	<-ctx.Done()
	slog.Info("Shutting down XDP guard daemon...")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_ = server.Shutdown(shutdownCtx)
	_ = guard.Stop()
	slog.Info("XDP guard daemon stopped gracefully")
}
