package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/clickguard/clickguard/internal/config"
	"github.com/clickguard/clickguard/internal/ingest"
	"github.com/clickguard/clickguard/internal/storage"
	"github.com/clickguard/clickguard/internal/telemetry"
	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
)

func main() {
	cfg := config.Load()
	logger := telemetry.InitLogger(cfg.LogLevel)

	logger.Info("Starting ClickGuard Ingestion & Reporting API",
		"env", cfg.Env,
		"http_port", cfg.HTTPPort,
		"redis_addr", cfg.RedisAddr,
		"clickhouse_addr", cfg.ClickHouseAddr,
	)

	// Initialize Redis
	redisClient, err := storage.NewRedisClient(cfg.RedisAddr, cfg.RedisPassword, cfg.RedisDB)
	if err != nil {
		logger.Warn("Redis connection failed on startup (will retry on readiness probe)", "error", err)
	} else {
		logger.Info("Connected to Redis", "addr", cfg.RedisAddr)
		defer redisClient.Close()

		// Ensure consumer group exists
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		_ = redisClient.EnsureConsumerGroup(ctx, cfg.RedisStreamName, cfg.RedisConsumerGroup)
		cancel()
	}

	// Initialize ClickHouse
	chClient, err := storage.NewClickHouseClient(cfg.ClickHouseAddr, cfg.ClickHouseDB, cfg.ClickHouseUser, cfg.ClickHousePassword)
	if err != nil {
		logger.Warn("ClickHouse connection failed on startup (will retry on readiness probe)", "error", err)
	} else {
		logger.Info("Connected to ClickHouse", "addr", cfg.ClickHouseAddr, "db", cfg.ClickHouseDB)
		defer chClient.Close()
	}

	// Deduplicator & Backpressure
	var dedupe ingest.Deduplicator
	var bp *ingest.BackpressureController
	if redisClient != nil {
		dedupe = ingest.NewRedisDeduplicator(redisClient, cfg.RedisDedupeTTL)
		bp = ingest.NewBackpressureController(redisClient, cfg.RedisStreamName, cfg.RedisMaxQueueDepth)
		defer bp.Close()
	} else {
		dedupe = ingest.NewMemoryDeduplicator(cfg.RedisDedupeTTL)
	}

	// Reporting Service backed by ClickHouse
	reportingService := storage.NewReportingService(chClient, redisClient)

	// Ingestion Handler
	chPingFunc := func(ctx context.Context) error {
		if chClient == nil {
			return errors.New("clickhouse not initialized")
		}
		return chClient.Ping(ctx)
	}

	handler := ingest.NewIngestHandler(
		redisClient,
		cfg.RedisStreamName,
		dedupe,
		bp,
		reportingService,
		chPingFunc,
	)

	// Pluggable Stream Producer (Kafka/Redpanda or Redis Streams)
	if cfg.StreamDriver == "kafka" {
		logger.Info("Using Kafka/Redpanda stream buffer", "brokers", cfg.KafkaBrokers, "topic", cfg.KafkaTopic)
		kafkaProd := storage.NewKafkaProducer(cfg.KafkaBrokers, cfg.KafkaTopic)
		defer kafkaProd.Close()
		handler.SetProducer(kafkaProd)
	} else if redisClient != nil {
		logger.Info("Using Redis Streams buffer", "stream", cfg.RedisStreamName)
		handler.SetProducer(storage.NewRedisStreamProducer(redisClient, cfg.RedisStreamName))
	}

	// Router setup
	r := chi.NewRouter()
	r.Use(middleware.RequestID)
	r.Use(middleware.RealIP)
	r.Use(middleware.Recoverer)
	r.Use(middleware.Timeout(10 * time.Second))

	// Structured HTTP Logger middleware
	r.Use(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
			t1 := time.Now()
			next.ServeHTTP(ww, r)
			if r.URL.Path != "/healthz" && r.URL.Path != "/metrics" {
				logger.Debug("HTTP request",
					"method", r.Method,
					"path", r.URL.Path,
					"status", ww.Status(),
					"duration_ms", time.Since(t1).Milliseconds(),
					"ip", r.RemoteAddr,
				)
			}
		})
	})

	handler.RegisterRoutes(r)

	server := &http.Server{
		Addr:         fmt.Sprintf(":%s", cfg.HTTPPort),
		Handler:      r,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  120 * time.Second,
	}

	// Graceful shutdown channel
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)

	go func() {
		logger.Info("ClickGuard API listening", "addr", server.Addr)
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("HTTP server error", "error", err)
			os.Exit(1)
		}
	}()

	<-stop
	logger.Info("Shutting down API server gracefully...")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := server.Shutdown(shutdownCtx); err != nil {
		logger.Error("HTTP server forced to shutdown", "error", err)
	}
	logger.Info("ClickGuard API server stopped cleanly")
}
