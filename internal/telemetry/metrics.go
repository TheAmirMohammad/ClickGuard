package telemetry

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	// Ingestion Metrics
	IngestEventsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "clickguard_ingest_events_total",
			Help: "Total number of ad telemetry events received by ingestion API",
		},
		[]string{"event_type", "status"},
	)

	IngestDurationSeconds = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "clickguard_ingest_duration_seconds",
			Help:    "Latency of event ingestion HTTP endpoint",
			Buckets: []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25},
		},
		[]string{"event_type"},
	)

	IngestDuplicatesTotal = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "clickguard_ingest_duplicates_total",
			Help: "Total duplicate events dropped by idempotency key check",
		},
	)

	IngestBackpressureRejectedTotal = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "clickguard_ingest_backpressure_rejected_total",
			Help: "Total events rejected due to Redis stream buffer backpressure threshold",
		},
	)

	RedisStreamDepth = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "clickguard_redis_stream_depth",
			Help: "Current depth of unconsumed events in Redis Stream buffer",
		},
	)

	// Consumer & Processing Metrics
	ConsumerEventsProcessedTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "clickguard_consumer_events_processed_total",
			Help: "Total events processed by the stream consumer",
		},
		[]string{"event_type", "is_fraud", "fraud_reason"},
	)

	ConsumerProcessingDurationSeconds = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "clickguard_consumer_processing_duration_seconds",
			Help:    "Latency of consumer enrichment, scoring, and batch staging",
			Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5},
		},
	)

	RulesTriggeredTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "clickguard_rules_triggered_total",
			Help: "Count of deterministic fraud rules triggered",
		},
		[]string{"rule_name"},
	)

	// ML Inference Metrics
	MLScoreDurationSeconds = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "clickguard_ml_score_duration_seconds",
			Help:    "Latency of ML inference service HTTP calls",
			Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.15, 0.25, 0.5},
		},
	)

	MLCircuitBreakerTrippedTotal = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "clickguard_ml_circuit_breaker_tripped_total",
			Help: "Number of times ML circuit breaker opened and fell back to rule-only scoring",
		},
	)

	// ClickHouse Batching Metrics
	ClickHouseBatchesTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "clickguard_clickhouse_batches_total",
			Help: "Total batches inserted into ClickHouse",
		},
		[]string{"table", "status"},
	)

	ClickHouseBatchSize = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "clickguard_clickhouse_batch_size",
			Help:    "Distribution of batch sizes flushed to ClickHouse",
			Buckets: []float64{100, 500, 1000, 2500, 5000, 7500, 10000},
		},
		[]string{"table"},
	)

	ClickHouseFlushDurationSeconds = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "clickguard_clickhouse_flush_duration_seconds",
			Help:    "Latency of flushing a batch to ClickHouse",
			Buckets: []float64{0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5},
		},
		[]string{"table"},
	)
)
