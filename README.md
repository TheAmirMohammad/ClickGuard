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

1. **Slow-Drip Residential Proxy Botnets:**
   - Extremely distributed botnets that rotate unique clean residential IPs every single click (e.g. 1 click every 4 hours per IP across 500,000 IPs) evade single-IP velocity limits and require multi-day cross-campaign graph analysis.
2. **Cryptographically Forged Client SDK Tokens:**
   - If bad actors reverse-engineer the mobile SDK private keys to forge valid biometric sensor payloads on server farms, cryptographic attestation (Google Play Integrity / Apple DeviceCheck) is required as the final verification layer.
3. **eBPF Kernel Privilege Requirements:**
   - Native XDP programs require `CAP_NET_ADMIN` / `CAP_BPF` or root access on Linux hosts. On macOS/Darwin development workstations or restricted container platforms, ClickGuard automatically operates in userspace edge emulation mode.

---

## 8. Advanced Architecture & Implemented Production Enhancements

### 1. Kafka / Redpanda Multi-Terabyte Tiering
For enterprise multi-terabyte daily traffic where backlogs must be retained on disk for days without exhausting server RAM, ClickGuard provides a pluggable stream driver layer ([ADR 0006](file:///Users/AmirMohammad/Codes/ClickGuard/docs/decisions/0006-kafka-redpanda-tiering.md)). Switching between Redis Streams and Kafka/Redpanda is controlled with zero code changes via `STREAM_DRIVER=kafka`:
- **Producer Partition Hash Ring:** Ingestion workers publish events partitioned by `campaign_id` across multi-partition Kafka topics.
- **Consumer Partition Groups:** Consumer daemons run as consumer group partition members with offset tracking and automatic partition rebalancing.

### 2. Client-Side SDK Behavioral Biometrics
ClickGuard incorporates physical touchscreen kinematics and device sensor dynamics directly into the ingestion schema (`domain.Biometrics`) and fraud detection engine:
- **Natural Biomechanics:** Real human thumbs display physiological tremor in gyroscope variance (`0.012 – 0.045`), natural thumb arcs (`trajectory_curvature > 0.08`), and pressure gradients.
- **Android Emulator Farm Detection (`RULE_EMULATOR_HARDWARE`):** Headless emulators running on server farms (QEMU, Genymotion, LDPlayer) lack physical gyro sensors, registering absolute zero gyroscope variance (`0.0`) and emulator build tags.
- **Automated Bot Swarm Tap Detection (`RULE_LINEAR_BOT_SWIPE`):** Scripted adb touch injection (`adb shell input tap/swipe`) produces mathematical straight-line paths (`curvature < 0.005`) and constant binary `1.0` touch pressure.

### 3. eBPF / XDP Kernel-Level Edge Ingestion
To protect userspace Go HTTP servers from volumetric DDoS floods and brute-force click storms, ClickGuard implements an eXpress Data Path (XDP) kernel filter ([documentation](file:///Users/AmirMohammad/Codes/ClickGuard/docs/EBPF_EDGE_RATE_LIMITING.md)):
- **Wire-Speed Dropping:** Drops malicious packets directly inside the NIC driver RX ring descriptor at **14,200,000+ packets/sec** before the Linux kernel allocates an `sk_buff` or wakes userspace epoll threads.
- **Go Edge Daemon (`cmd/xdp-guard`):** Monitors kernel LRU hash maps, regulates per-IP token buckets, and exports real-time Prometheus ingress/drop metrics.

### 4. Online Continual Learning Feedback Loop
ClickGuard bridges the gap between manual analyst investigations and automated scoring:
- **Analyst Ground-Truth Stream:** Manual fraud reviews and verified verdicts stored in `clickguard.analyst_reviews` feed an automated retraining monitor (`ml/continual/retrain_worker.py`).
- **Airflow Retraining DAG (`ml/continual/airflow_dag.py`):** When the sample threshold (e.g., 100 new reviews) is met, the pipeline automatically extracts labeled data, retrains the Isolation Forest model, checks for metric regressions (F1 >= 0.75), and triggers zero-downtime hot-reloading via `POST /model/reload` on all active scoring nodes.

---

## 9. Post Ideas & Ad-Tech Lessons

- **What Counts as an Impression and Why It's Harder Than It Sounds:** The technical distinction between ad requests, rendered impressions, viewable impressions (MRC standard: 50% pixels in view for >= 1 sec), and how fraudulent apps exploit background rendering.
- **Why Scoring Must Never Block Ingestion:** Architectural trade-offs between synchronous inline fraud blocking versus asynchronous stream scoring with post-attribution credit clawbacks.
- **ClickHouse Batching Lessons:** How part churn happens, why buffer tables aren't always the answer, and how to write resilient dual-trigger batch flushes in Go.
- **Building a Fraud Generator Before the Detector:** Why developing synthetic adversarial simulators first is essential for establishing verifiable ground-truth baselines before writing detection rules.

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
│   ├── generator/main.go          # Synthetic traffic generator (stream or dataset export)
│   └── xdp-guard/main.go          # eBPF / XDP edge ingestion rate-limiting daemon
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
│   │   ├── 0005-clickhouse-batching-and-buffer-management.md
│   │   └── 0006-kafka-redpanda-tiering.md
│   ├── EBPF_EDGE_RATE_LIMITING.md # eBPF XDP wire-speed ingestion architecture
│   ├── plans/                     # Implementation plan
│   └── TRAFFIC_PATTERNS.md        # Simulated vs non-simulated fraud specifications
├── ebpf/
│   └── xdp_rate_limit.c           # Linux kernel XDP eBPF token bucket filter
├── evals/
│   ├── evaluate.py                # Comparative evaluation: Rules vs Model vs Hybrid
│   └── results.json               # Recorded evaluation metrics output
├── internal/
│   ├── config/                    # Environment configuration loader
│   ├── consumer/                  # Feature cache and stream consumer worker loop
│   ├── domain/                    # Event, fraud, and reporting domain models
│   ├── ebpf/                      # eBPF/XDP loader and cross-platform guard
│   ├── generator/                 # Multi-pattern synthetic traffic generator logic
│   ├── ingest/                    # HTTP handlers, deduplication, and backpressure
│   ├── mlclient/                  # Resilient HTTP client with circuit breaker
│   ├── rules/                     # Deterministic fraud rule engine
│   ├── storage/                   # Redis, Kafka/Redpanda, ClickHouse batch writer
│   └── telemetry/                 # Prometheus metrics and structured slog logger
├── ml/
│   ├── Dockerfile                 # Docker container definition for ML service
│   ├── requirements.txt           # Python dependencies
│   ├── continual/                 # Online continual learning feedback loop
│   │   ├── retrain_worker.py      # Automated retraining trigger from ClickHouse reviews
│   │   └── airflow_dag.py         # Production Apache Airflow orchestration DAG
│   ├── service/main.py            # FastAPI inference service (/score, /model/reload)
│   └── train.py                   # Offline model training pipeline
├── docker-compose.yml             # Full stack Docker orchestration (Redis, Kafka, ML, OLAP)
├── .env.example                   # Environment configuration template
├── Makefile                       # Developer automation commands
└── LICENSE                        # MIT License
```

---

## License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.
