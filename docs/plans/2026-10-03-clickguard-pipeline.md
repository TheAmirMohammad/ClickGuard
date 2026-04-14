# ClickGuard Implementation Plan: Ad-Fraud & Invalid-Click Detection Pipeline

> **For Agent:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** Build a production-grade, high-throughput ad-fraud and invalid-click detection pipeline with Go ingestion & stream processing, Redis Streams buffer, ClickHouse OLAP with materialized views, asynchronous Python ML anomaly detection (Isolation Forest), automated feedback loop from analyst reviews, and comprehensive observability.

**Architecture:** A Go HTTP ingestion service handles impression/click events with deduplication and backpressure, streaming into Redis Streams. A Go consumer enriches events against a Redis short-window feature cache, evaluates deterministic rules, asynchronously calls a Python FastAPI anomaly scoring service, and flushes batches into ClickHouse. A reporting API surfaces valid/invalid traffic breakdowns and captures analyst reviews for model retraining.

**Tech Stack:** Go 1.25, Redis Streams, ClickHouse (MergeTree & Materialized Views), Python 3.14 / FastAPI / scikit-learn, Prometheus, Grafana, Docker Compose.

---

### Task 1: Project Standards Foundation (License, Env, ADRs, OpenAPI)
- Create `LICENSE` (MIT)
- Create `.env.example`
- Create `docs/decisions/`:
  - `0001-redis-streams-over-kafka.md`
  - `0002-clickhouse-olap-and-materialized-views.md`
  - `0003-asynchronous-ml-scoring-service.md`
  - `0004-at-least-once-delivery-with-idempotent-writes.md`
  - `0005-clickhouse-batching-and-buffer-management.md`
- Create `api/openapi.yaml` documenting all endpoints:
  - `POST /v1/events`
  - `GET /v1/campaigns/{id}/quality`
  - `POST /v1/clicks/{id}/review`
  - `GET /v1/models`
  - `/healthz` & `/metrics`

### Task 2: Domain Schema, Validation, and Synthetic Traffic Generator
- Create `internal/domain/event.go`: Impression and Click models, EventType, validation, JSON tags.
- Create `internal/domain/fraud.go`: Fraud rules, labels (`valid`, `click_injection`, `orphan_click`, `device_velocity`, `ip_velocity`, `bot_user_agent`, `datacenter_ip`, `ml_anomaly`), scoring structs.
- Create `cmd/generator/main.go`:
  - Synthetic traffic generator simulating:
    1. Legitimate organic traffic (normal human delay 1.2s - 20s, residential IPs, realistic browsers)
    2. Legitimate burst traffic (promotional surge)
    3. Click spamming / high velocity (device & IP flood)
    4. Click injection (impossible sub-50ms click after impression)
    5. Orphan clicks (click without impression)
    6. Datacenter / bot crawler traffic (cloud CIDRs, headless user agents)
  - Features dual mode: live HTTP streaming or offline dataset generator (`--output=data.jsonl` or `--output=data.csv`) with ground truth labels.
- Test traffic generation logic with unit tests.

### Task 3: Ingestion Service, Deduplication, and Backpressure
- Create `internal/telemetry/metrics.go` (Prometheus metrics) and `internal/telemetry/logger.go` (structured slog).
- Create `internal/storage/redis.go` (Redis client connection, stream appending).
- Create `internal/ingest/dedupe.go` (Redis SETNX idempotency key with TTL).
- Create `internal/ingest/backpressure.go` (Redis Stream XLEN check, returns 429/503 when depth exceeds threshold).
- Create `internal/ingest/handler.go` (`/v1/events` single & batch endpoints, `/healthz`, `/metrics`).
- Create `cmd/api/main.go` (Go HTTP server).
- Unit and integration tests for deduplication and backpressure.

### Task 4: ClickHouse Infrastructure, Schemas, and Batch Writer
- Create `deploy/clickhouse/init.sql`:
  - `raw_impressions` (MergeTree)
  - `raw_clicks` (MergeTree)
  - `scored_clicks` (ReplacingMergeTree partitioned by month, ordered by campaign, timestamp, click_id)
  - `analyst_reviews` (ReplacingMergeTree)
  - `hourly_campaign_quality_mv` (Materialized View aggregating valid vs invalid counts, fraud reasons)
  - `hourly_placement_quality_mv`
- Create `internal/storage/clickhouse.go`:
  - Thread-safe batch buffer with dual flush triggers: max batch size (e.g. 5,000 items) OR max flush timeout (e.g. 1 second).
  - Clean graceful shutdown flushes remaining buffer.
- Unit tests with mock ClickHouse driver and batching verification.

### Task 5: Feature Cache, Deterministic Rule Engine, and Consumer Pipeline
- Create `internal/consumer/feature_cache.go`:
  - Impression cache in Redis: `SETEX impression:<id> 3600 <metadata>`
  - Rolling device and IP velocity tracking using Redis atomic counters / expiring sliding windows.
- Create `internal/rules/engine.go`:
  - Deterministic evaluation rules:
    - Click injection (< 100ms)
    - Orphan clicks (missing impression)
    - High device click velocity (> 5 clicks in 10s, > 20 clicks in 60s)
    - High IP click velocity (> 15 clicks in 10s)
    - Known bot user agents (Puppeteer, curl, HeadlessChrome, Python-requests, Scrapy)
    - Datacenter IP ranges (AWS, GCP, DigitalOcean, Hetzner, OVH CIDR lookup)
- Unit tests verifying every fraud rule triggers accurately on edge cases.

### Task 6: Python ML Scoring Service, Offline Training, and Retraining Pipeline
- Create `ml/train.py`:
  - Offline model training script: reads synthetic dataset, engineers features (`click_to_impression_ms`, `ip_velocity_10s`, `device_velocity_10s`, `is_datacenter_ip`, `is_bot_ua`, `hour_sin`, `hour_cos`), trains Isolation Forest anomaly detector + CalibratedClassifier, calculates drift baseline, exports artifact to `ml/models/clickguard_model.joblib`.
- Create `ml/service/main.py`:
  - FastAPI service exposing `POST /score` (single & batch), `GET /drift/check`, `GET /healthz`, `GET /metrics`.
- Create `ml/retrain.py`:
  - Incorporates analyst review labels from ClickHouse/feedback queue to update model weights.
- Create `internal/mlclient/client.go`:
  - Go HTTP client calling FastAPI `/score` with timeout, circuit breaker, and automatic fallback to rule-only scoring on failure.

### Task 7: Consumer Service & Reporting / Analyst Review API
- Create `internal/consumer/worker.go`:
  - Redis consumer group loop (`XREADGROUP`, `XAUTOCLAIM` for stuck unacked entries).
  - Coordinates feature lookup, rule evaluation, ML scoring, and ClickHouse batch enqueue.
  - Acknowledges Redis Stream (`XACK`) only after successful ClickHouse batch write.
- Create `cmd/consumer/main.go` executable.
- Implement Reporting API in `internal/ingest/handler.go`:
  - `GET /v1/campaigns/{id}/quality`: Queries ClickHouse materialized view for hourly breakdowns.
  - `POST /v1/clicks/{id}/review`: Accepts analyst ground truth verdict, writes to ClickHouse & retrain queue.
  - `GET /v1/models`: Returns active model metadata and drift statistics.
- End-to-end integration tests for the full pipeline.

### Task 8: Observability (Prometheus, Grafana, Healthz) & Docker Compose
- Create `deploy/prometheus/prometheus.yml`: Scrapes ingestion API, consumer, ClickHouse, and Python ML service.
- Create `deploy/grafana/dashboards/clickguard-overview.json`: Visualizes ingestion throughput, fraud rate, rule trigger breakdown, ML inference latency, ClickHouse parts and flush duration.
- Create Grafana datasource and dashboard provisioning files.
- Create root `docker-compose.yml` orchestrating Redis, ClickHouse, Ingestion API, Consumer, Python ML Service, Prometheus, and Grafana.

### Task 9: Evaluation Suite, Chaos Replay Test, and Benchmarks
- Create `evals/evaluate.py`:
  - Evaluates labeled test traffic against 3 configurations:
    1. Rules only
    2. Model only
    3. Combined (Hybrid)
  - Computes Precision, Recall, F1-Score, False Positive Rate, and latency.
- Create `benchmarks/load_test.go`:
  - High-performance concurrent load generator measuring sustained throughput (events/sec) and p50, p95, p99 latency.
- Create `benchmarks/chaos_replay_test.sh`:
  - Ingests events, abruptly kills consumer / restarts ClickHouse, verifies Redis Streams PEL (Pending Entries List) preserves all unacked messages, resumes consumer, and verifies zero data loss in ClickHouse.
- Run benchmarks and evals locally, record real numbers in `benchmarks/RESULTS.md`.

### Task 10: CI/CD, Documentation, and Final Polish
- Create `.github/workflows/ci.yml`:
  - Go tests and linting.
  - Python tests, ruff, and type check.
  - Docker Compose build verification.
- Create `Makefile` with clean developer commands: `make build`, `make test`, `make lint`, `make docker-up`, `make bench`, `make eval`.
- Write comprehensive `README.md`:
  - One-paragraph problem statement.
  - Architecture diagram (Mermaid + ASCII).
  - `docker compose up` quickstart.
  - Real benchmark numbers (throughput, latency, hardware specs).
  - Comparative analysis: Rules only vs Model only vs Combined.
  - Honest limitations (fraud patterns covered vs not covered, single-node limits).
  - "What I would do next" section.
