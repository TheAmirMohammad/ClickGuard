package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/clickguard/clickguard/internal/config"
	"github.com/clickguard/clickguard/internal/consumer"
	"github.com/clickguard/clickguard/internal/mlclient"
	"github.com/clickguard/clickguard/internal/rules"
	"github.com/clickguard/clickguard/internal/storage"
	"github.com/clickguard/clickguard/internal/telemetry"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func main() {
	cfg := config.Load()
	logger := telemetry.InitLogger(cfg.LogLevel)

	logger.Info("Starting ClickGuard Stream Consumer Worker",
		"env", cfg.Env,
		"stream", cfg.RedisStreamName,
		"group", cfg.RedisConsumerGroup,
		"consumer", cfg.RedisConsumerName,
		"ml_service", cfg.MLServiceURL,
	)

	// 1. Connect Redis
	redisClient, err := storage.NewRedisClient(cfg.RedisAddr, cfg.RedisPassword, cfg.RedisDB)
	if err != nil {
		logger.Warn("Redis connection failed on startup", "error", err)
	} else {
		logger.Info("Connected to Redis stream buffer", "addr", cfg.RedisAddr)
		defer redisClient.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		_ = redisClient.EnsureConsumerGroup(ctx, cfg.RedisStreamName, cfg.RedisConsumerGroup)
		cancel()
	}

	// 2. Connect ClickHouse
	chClient, err := storage.NewClickHouseClient(cfg.ClickHouseAddr, cfg.ClickHouseDB, cfg.ClickHouseUser, cfg.ClickHousePassword)
	if err != nil {
		logger.Warn("ClickHouse connection failed on startup", "error", err)
	} else {
		logger.Info("Connected to ClickHouse OLAP", "addr", cfg.ClickHouseAddr)
		defer chClient.Close()
	}

	// 3. Batch Writer for ClickHouse
	batchWriter := storage.NewBatchWriter(chClient, cfg.ClickHouseBatchSize, cfg.ClickHouseFlushInterval)
	defer batchWriter.Close()

	// 4. Feature Cache
	var featureCache consumer.FeatureCache
	if redisClient != nil {
		featureCache = consumer.NewRedisFeatureCache(redisClient)
	} else {
		featureCache = consumer.NewMemoryFeatureCache()
	}

	// 5. Deterministic Rule Engine
	ruleCfg := rules.RuleConfig{
		MinClickToImpressionMs: cfg.RuleMinClickToImpressionMs,
		DeviceVelocity10sLimit: cfg.RuleDeviceVelocity10sLimit,
		DeviceVelocity60sLimit: cfg.RuleDeviceVelocity60sLimit,
		IPVelocity10sLimit:     cfg.RuleIPVelocity10sLimit,
	}
	ruleEngine := rules.NewEngine(ruleCfg)

	// 6. Asynchronous ML Scoring Client
	mlClient := mlclient.NewClient(cfg.MLServiceURL, cfg.MLTimeout, cfg.MLAnomalyThreshold, cfg.MLCircuitBreakerThreshold)

	// 7. Worker
	worker := consumer.NewWorker(
		redisClient,
		cfg.RedisStreamName,
		cfg.RedisConsumerGroup,
		cfg.RedisConsumerName,
		featureCache,
		ruleEngine,
		mlClient,
		batchWriter,
	)

	// Pluggable Stream Consumer (Kafka/Redpanda or Redis Streams)
	if cfg.StreamDriver == "kafka" {
		logger.Info("Using Kafka/Redpanda consumer group", "brokers", cfg.KafkaBrokers, "topic", cfg.KafkaTopic, "group", cfg.KafkaConsumerGroup)
		kafkaCons := storage.NewKafkaConsumer(cfg.KafkaBrokers, cfg.KafkaTopic, cfg.KafkaConsumerGroup)
		defer kafkaCons.Close()
		worker.SetStreamConsumer(kafkaCons)
	} else if redisClient != nil {
		logger.Info("Using Redis Streams consumer group", "stream", cfg.RedisStreamName, "group", cfg.RedisConsumerGroup)
		worker.SetStreamConsumer(storage.NewRedisStreamConsumer(redisClient, cfg.RedisStreamName, cfg.RedisConsumerGroup, cfg.RedisConsumerName))
	}

	ctx, cancelWorker := context.WithCancel(context.Background())
	worker.Start(ctx)

	// Observability HTTP server for consumer metrics & health
	metricsMux := http.NewServeMux()
	metricsMux.Handle("/metrics", promhttp.Handler())
	metricsMux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})

	metricsServer := &http.Server{
		Addr:    fmt.Sprintf(":%s", cfg.MetricsPort),
		Handler: metricsMux,
	}

	go func() {
		logger.Info("Consumer metrics server listening", "addr", metricsServer.Addr)
		_ = metricsServer.ListenAndServe()
	}()

	// Graceful shutdown
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)

	<-stop
	logger.Info("Stopping consumer worker gracefully...")

	cancelWorker()
	worker.Stop()

	// Flush remaining ClickHouse batches
	logger.Info("Flushing pending batches to ClickHouse...")
	_ = batchWriter.Close()

	shutdownCtx, cancelMetrics := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelMetrics()
	_ = metricsServer.Shutdown(shutdownCtx)

	logger.Info("ClickGuard consumer stopped cleanly")
}
