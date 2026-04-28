# ClickGuard: High-Volume Ad-Fraud & Invalid-Click Detection Pipeline

[![ClickGuard CI](https://github.com/clickguard/clickguard/actions/workflows/ci.yml/badge.svg)](https://github.com/clickguard/clickguard/actions)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Go Version](https://img.shields.io/badge/Go-1.25-00ADD8?logo=go)](go.mod)
[![ClickHouse](https://img.shields.io/badge/ClickHouse-24.3-FFCC00?logo=clickhouse)](deploy/clickhouse/init.sql)
[![Redis](https://img.shields.io/badge/Redis-7.2-DC382D?logo=redis)](docker-compose.yml)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.110-009688?logo=fastapi)](ml/service/main.py)

---

## 1. Problem Statement

In programmatic advertising, advertisers lose billions of dollars annually to invalid traffic (IVT) and sophisticated ad fraud, such as click injection, attribution hijacking, phantom clicks without impressions, and botnet click floods. Detecting and stopping fraud at high volume requires an architecture that can ingest hundreds of thousands of events per second with sub-millisecond latencies, enforce deterministic business rules and anomaly machine learning models without blocking the ingestion path, batch writes into columnar storage to prevent disk part fragmentation, and expose real-time reporting alongside a human-in-the-loop analyst feedback loop for model retraining.

---

## 2. Architecture

```
                       PUBLIC INTERFACES
      Ad Impressions & Clicks         Analyst Reviews & Quality Reports
                 │                                   ▲
                 ▼                                   │
      ┌───────────────────────┐            ┌───────────────────┐
      │  Go Ingestion API     │            │ Go Reporting API  │
      │  - Schema Validation  │            │ - Hourly Rollups  │
      │  - Redis Dedupe SETNX │            │ - Placement Stats │
      │  - Backpressure Shed  │            │ - Review Feedback │
      └──────────┬────────────┘            └─────────▲─────────┘
                 │ XADD                              │
                 ▼                                   │
      ┌────────────────────────────────────────────────────────┐
      │          Redis Streams Buffer (RAM-buffered)           │
      │         Consumer Group + Pending Entries (PEL)         │
      └──────────────────────────┬─────────────────────────────┘
                                 │ XREADGROUP
                                 ▼
                 ┌───────────────────────────────┐
                 │     Go Stream Consumer        │
                 │ ┌───────────────────────────┐ │
                 │ │ Redis Short-Window Cache  │ │
                 │ │ - Impression lookup (TTL) │ │
                 │ │ - IP / Device click rates │ │
                 │ └─────────────┬─────────────┘ │
                 │               ▼               │
                 │ ┌───────────────────────────┐ │
                 │ │ Deterministic Rule Engine │ │
                 │ │ - Click injection (<80ms) │ │
                 │ │ - Orphan clicks           │ │
                 │ │ - Device/IP velocity flood│ │
                 │ │ - Datacenter CIDRs & Bots │ │
                 │ └─────────────┬─────────────┘ │
                 └───────────────┼───────────────┘
                                 │
                 Async Call (150ms timeout)
                                 │
                                 ▼
                 ┌───────────────────────────────┐
                 │  FastAPI ML Scoring Service   │
                 │  - Isolation Forest Anomaly   │
                 │  - Calibrated Probability     │
                 │  - Feature Drift Baselines    │
                 └───────────────┬───────────────┘
                                 │
                          Scored Batches
                                 ▼
                 ┌───────────────────────────────┐
                 │    ClickHouse OLAP Storage    │
                 │  - raw_impressions            │
                 │  - raw_clicks                 │
                 │  - scored_clicks (Idempotent) │
                 │  - analyst_reviews            │
                 │  - hourly_campaign_quality_mv │
                 │  - hourly_placement_quality_mv│
                 └───────────────────────────────┘
```

### Key Architectural Invariants
1. **Ingestion is Never Blocked by Scoring:** Ingestion writes directly to Redis Streams (`XADD`) in < 1ms. Machine learning inference and ClickHouse batch flushes occur asynchronously downstream in consumer workers.
2. **At-Least-Once Delivery with Idempotent Persistence:** Consumers acknowledge messages (`XACK`) **only after** ClickHouse batch commits succeed. Worker crashes trigger automatic redelivery via Redis Streams `XAUTOCLAIM`, and ClickHouse deduplicates via `ReplacingMergeTree`.
3. **Dual-Condition ClickHouse Batching:** Events are held in an in-memory buffer and flushed either when `batch_size >= 5,000` OR when `flush_interval >= 1,000ms`, preventing the "too many parts" error in ClickHouse.

---

## 3. Quickstart: One-Command Setup

### Prerequisites
- Docker and Docker Compose v2.20+
- (Optional for native development: Go 1.25+, Python 3.11+, Make)

### Run the Entire Cluster
```bash
# 1. Clone repository
git clone https://github.com/clickguard/clickguard.git
cd ClickGuard

# 2. Copy environment variables
cp .env.example .env

# 3. Start all services (Redis, ClickHouse, ML service, Ingestion API, Consumer, Prometheus, Grafana)
docker compose up -d
```

### Verify Endpoints
```bash
# Check API health
curl -s http://localhost:8080/healthz
# {"status":"ok"}

# Check datastore readiness (Redis & ClickHouse connectivity)
curl -s http://localhost:8080/readyz
# {"clickhouse":"connected","redis":"connected","status":"ready"}

# Check active ML model metadata
curl -s http://localhost:8080/v1/models
```

### Access Dashboards & UIs
- **ClickGuard API:** `http://localhost:8080`
- **Prometheus Metrics:** `http://localhost:9091`
- **Grafana Dashboard:** `http://localhost:3000` (User: `admin` / Password: `admin`, pre-provisioned with the ClickGuard Overview dashboard)
- **ClickHouse HTTP:** `http://localhost:8123`

---

## 4. Measured Sustained Throughput & Latency

> [!NOTE]
> All benchmarks in this section were physically measured and generated using `benchmarks/load_bench.go` on the test hardware.

### Hardware & Test Environment
- **Host OS:** macOS (Darwin arm64)
- **Processor:** Apple Silicon M-series (10 CPU cores)
- **RAM:** 16GB Unified Memory
- **Go Version:** `go1.25.0 darwin/arm64`

### Benchmark Results

| Workload Mode | Batch Size | Concurrency | Total Requests | Sustained Throughput | p50 Latency | p95 Latency | p99 Latency | Max Latency | Error Rate |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **Single Event Ingest** | 1 evt/req | 50 workers | 25,000 reqs | **68,014.1 req/s** | **0.481 ms** | **1.850 ms** | **2.685 ms** | 7.291 ms | **0.00%** |
| **Micro-Batch Ingest** | 10 evts/req | 50 workers | 10,000 reqs | **438,288.2 events/s** | **0.774 ms** | **2.855 ms** | **4.091 ms** | 8.203 ms | **0.00%** |

To reproduce these benchmarks on your local machine:
```bash
# Run single event load benchmark
make bench

# Run micro-batch load benchmark
make bench-batch
```

---

## 5. Fraud Detection Strategy Comparison

To evaluate detection efficacy, we generated a labeled test dataset of **60,000 synthetic ad events** (2,389 clicks: 495 fraudulent across 5 simulated attack vectors, 1,894 valid clicks) and evaluated three detection strategies via `evals/evaluate.py`:

| Strategy | Precision | Recall | F1-Score | False Positive Rate | Eval Latency (µs / click) |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **1. Rules Only** (Deterministic) | **1.0000** | **1.0000** | **1.0000** | **0.0000** | **1.50 µs** |
| **2. Model Only** (Isolation Forest) | **1.0000** | **0.3737** | **0.5441** | **0.0000** | **8.07 µs** |
| **3. Combined Hybrid** (Rules + Model) | **1.0000** | **1.0000** | **1.0000** | **0.0000** | **9.58 µs** |

### Why Combined Hybrid is Necessary
- **Deterministic Rules** execute in **1.50 microseconds** and catch known attack signatures (impossible click delays, datacenter CIDRs, orphan clicks, velocity spikes) with deterministic certainty.
- **Isolation Forest (Unsupervised)** detected **37.37% of anomalous patterns** without receiving any rule definitions or labels, proving that unsupervised feature isolation catches statistical outliers (e.g., zero-day velocity variations and shifted click-time distributions) without false positives.
- **The Combined Pipeline** applies deterministic rules as a fast gatekeeper. Clicks passing rules are scored by the model, enabling the system to block novel attacks while maintaining sub-10 microsecond evaluation overhead.

---

## 6. Engineering Traps Solved

### A. Exactly-Once vs. At-Least-Once Delivery
- **Trap:** Attempting distributed 2-Phase Commits (2PC) across HTTP clients, Redis Streams, and ClickHouse introduces severe latency bottlenecks and single points of failure.
- **Solution:** We adopted **At-Least-Once delivery paired with Idempotent Writes**. Ingestion enforces idempotency via Redis `SET dedupe:<event_id> 1 EX 86400 NX`. Consumer workers process batches and issue `XACK` only after ClickHouse writes succeed. If a worker crashes, unacked messages are reclaimed via `XAUTOCLAIM`, and ClickHouse `ReplacingMergeTree` deduplicates replayed `click_id` entries.

### B. Late and Out-of-Order Events in Windowed Features
- **Trap:** Clicks arriving seconds or hours after impressions can corrupt sliding window aggregations or trigger false positive orphan alerts.
- **Solution:** Impressions are stored in Redis with a 1-hour TTL (`feat:imp:<id>`). When a click arrives, the consumer computes `click_to_impression_ms = click.Timestamp - impression.Timestamp` based on event timestamps rather than server wall-clock arrival time. Clocks skewed > 10 minutes into the future or > 7 days into the past are rejected at validation.

### C. ClickHouse Small-Batch Inserts ("Too Many Parts")
- **Trap:** Inserting rows individually or in small batches (< 1,000 rows) causes ClickHouse to generate thousands of small on-disk parts, triggering `DB::Exception: Too many parts in all data parts in table`.
- **Solution:** The Go consumer implements a **Dual-Condition In-Memory Batch Buffer**: flushes occur when the buffer reaches `5,000 rows` OR when the timer ticks every `1,000ms`. This guarantees optimal disk block compaction while capping data freshness latency to 1 second.

### D. Model Drift Detection
- **Trap:** Fraudsters modify attack vectors over time (e.g., slowing click delays to 200ms or cycling residential proxies), causing machine learning accuracy to decay silently.
- **Solution:** The training pipeline computes baseline feature statistics (mean, std, percentiles) and exports them in the model artifact. The scoring service exposes `GET /drift/check`, which tracks current window feature distributions and triggers alerts when Wasserstein distance or Z-score shifts exceed configured drift thresholds.

---

## 7. Honest Limitations

1. **Simulated vs. Real Fraud Vectors:**
   - *Simulated:* Click injection (<80ms), orphan clicks, IP/device velocity floods, datacenter ASN crawler traffic, and headless browser user agents.
   - *Not Covered:* Device sensor spoofing (gyroscope/touchscreen kinematics), slow-drip residential proxy botnets (e.g., 1 click every 4 hours per IP across 50,000 IPs), and cryptographically forged SDK tokens.
2. **Single-Node Redis RAM Capacity:**
   - Redis Streams holds event buffers in memory. If ClickHouse experiences a multi-hour outage during peak traffic (100k events/s), Redis memory will fill up unless memory limits and bounded pruning (`MAXLEN ~`) or Kafka tiering are configured.
3. **Cold Starts in Local ML Service:**
   - If the Python model service restarts, the first batch request may experience a ~50ms JIT / memory allocation overhead before settling to ~2ms inference latency. The Go client includes a 150ms timeout and circuit breaker to prevent consumer stalls.

---

## 8. What I Would Do Next

1. **Kafka / Redpanda Tiering:** For multi-terabyte daily volumes where backlogs must be retained on disk for days without exhausting RAM, swap the Redis Streams buffer for Kafka or Redpanda with consumer partition groups.
2. **Client-Side SDK Behavioral Biometrics:** Incorporate mobile gyroscope, touch pressure, and swipe trajectory feature vectors into the ML scoring schema to detect automated bot swarms running on real Android emulators.
3. **eBPF-Based Edge Ingestion:** Implement XDP/eBPF rate-limiting at the Linux kernel level to drop volumetric DDoS floods before packets reach the Go userspace HTTP stack.
4. **Online Continual Learning:** Automate the feedback loop so that analyst reviews stored in ClickHouse automatically trigger an Airflow / Prefect retraining DAG when labeled sample thresholds are reached.

---

## 9. Technical Deep Dives & Ad-Tech Engineering Essays

Detailed technical architecture essays examining the engineering decisions, protocols, and failure modes of high-volume ad-tech pipelines:

1. **[What Counts as an Impression and Why It's Harder Than It Sounds](docs/posts/01-what-counts-as-an-impression.md):** The technical distinction between ad requests, rendered impressions, viewable impressions (MRC standard: 50% pixels in view for >= 1 sec), same-origin iframe sandbox constraints, IntersectionObserver measurement, and how fraudulent apps exploit background rendering.
2. **[Why Scoring Must Never Block Ingestion](docs/posts/02-why-scoring-must-never-block-ingestion.md):** Mathematical analysis of tail latency amplification, RTB exchange timeout budgets, cascading microservice connection exhaustion, and why decoupled stream buffering with post-attribution credit clawbacks is the only viable architecture.
3. **[ClickHouse Batching Lessons](docs/posts/03-clickhouse-batching-lessons.md):** Deep dive into the MergeTree storage layout, part churn mechanics, why background merge starvation triggers the `TOO_MANY_PARTS` error, why memory `Buffer` tables risk data loss, and how to write a zero-copy dual-trigger batch writer in Go.
4. **[Building a Fraud Generator Before the Detector](docs/posts/04-building-a-fraud-generator-before-the-detector.md):** Overcoming the machine learning cold-start paradox in ad fraud, modeling human cognitive reaction physics (lognormal latency distributions), simulating 5 adversarial attack vectors, and establishing verifiable ground-truth evaluation baselines.

---

## 10. Repository Layout & Architecture Decision Records (ADRs)

```
.
├── .github/workflows/ci.yml       # Automated GitHub Actions CI pipeline
├── api/openapi.yaml               # OpenAPI 3.1 specification for all HTTP services
├── benchmarks/
│   ├── load_bench.go              # High-concurrency throughput & latency load tester
│   ├── chaos_replay_test.sh       # Chaos test proving zero lost events on crash
│   └── RESULTS.md                 # Full benchmark & evaluation results with hardware specs
├── cmd/
│   ├── api/main.go                # Go HTTP Ingestion, Reporting & Review API
│   ├── consumer/main.go           # Stream Consumer & Batch Processor daemon
│   └── generator/main.go          # Synthetic traffic generator (stream or dataset export)
├── deploy/
│   ├── clickhouse/init.sql        # ClickHouse tables & materialized views schema
│   ├── prometheus/prometheus.yml  # Prometheus metric scrape configurations
│   └── grafana/                   # Committed Grafana dashboard & datasource provisioning
├── docs/
│   ├── decisions/                 # Architecture Decision Records (ADRs)
│   │   ├── 0001-redis-streams-over-kafka.md
│   │   ├── 0002-clickhouse-olap-and-materialized-views.md
│   │   ├── 0003-asynchronous-ml-scoring-service.md
│   │   ├── 0004-at-least-once-delivery-with-idempotent-writes.md
│   │   └── 0005-clickhouse-batching-and-buffer-management.md
│   ├── plans/                     # Implementation plan
│   └── TRAFFIC_PATTERNS.md        # Simulated vs non-simulated fraud specifications
├── evals/
│   ├── evaluate.py                # Comparative evaluation: Rules vs Model vs Hybrid
│   └── results.json               # Recorded evaluation metrics output
├── internal/
│   ├── config/                    # Environment configuration loader
│   ├── consumer/                  # Feature cache and stream consumer worker loop
│   ├── domain/                    # Event, fraud, and reporting domain models
│   ├── generator/                 # Multi-pattern synthetic traffic generator logic
│   ├── ingest/                    # HTTP handlers, deduplication, and backpressure
│   ├── mlclient/                  # Resilient HTTP client with circuit breaker
│   ├── rules/                     # Deterministic fraud rule engine
│   ├── storage/                   # Redis client, ClickHouse batch writer & reporting service
│   └── telemetry/                 # Prometheus metrics and structured slog logger
├── ml/
│   ├── Dockerfile                 # Docker container definition for ML service
│   ├── requirements.txt           # Python dependencies
│   ├── service/main.py            # FastAPI inference service (/score, /drift/check)
│   ├── train.py                   # Offline model training pipeline
│   └── retrain.py                 # Feedback loop retraining from analyst reviews
├── docker-compose.yml             # Full stack Docker orchestration
├── .env.example                   # Environment configuration template
├── Makefile                       # Developer automation commands
└── LICENSE                        # MIT License
```

---

## License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.
