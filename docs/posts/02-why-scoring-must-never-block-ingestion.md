# Why Scoring Must Never Block Ingestion: The Architecture of Asynchronous Fraud Detection

**Author:** Amir Mohammad  
**Topic:** Distributed Systems, Ingestion Throughput, and Real-Time Event Pipelines

---

## 1. The Naive Temptation: Synchronous Inline Fraud Blocking

When software engineers first design a fraud detection system, their initial instinct is almost always synchronous inline filtering:

```
                          SYNCHRONOUS INLINE INGESTION (ANTI-PATTERN)
  Client
     │
     │ 1. POST /v1/events (Click)
     ▼
┌────────────────────────────────────────────────────────────────────────┐
│  Ingestion Gateway                                                     │
│                                                                        │
│    2. Parse & Validate Payload                                         │
│    3. Query Redis Feature Cache (IP & Device velocity)  [ 1 - 2 ms ]   │
│    4. Call Python ML Scoring Microservice (HTTP/gRPC)   [ 15 - 50 ms ] │
│    5. Execute Complex Heuristic Rule Engine             [ 2 - 5 ms ]   │
│    6. Commit to OLTP Database                          [ 10 - 25 ms ]  │
│                                                                        │
│    Total Blocking Latency: 28 - 82 ms (p99 > 250 ms)                   │
└──────────────────────────────────┬─────────────────────────────────────┘
                                   │
                                   │ 7. Return 200 OK or 403 Forbidden
                                   ▼
                                Client
```

The logic seems intuitive: *Why accept a fraudulent click into our database if we can inspect it and reject it immediately with an HTTP 403 Forbidden?*

In production ad-tech and gaming ecosystems, **this architecture is a fatal operational trap**.

Under real-world conditions—where event streams reach 50,000 to 200,000 events per second with sudden 5x flash traffic bursts—synchronous inline scoring inevitably triggers cascading system collapse.

---

## 2. The Systems Math: Why Synchronous Ingestion Fails at Scale

### A. Tail Latency Amplification and Connection Starvation
Let’s examine what happens to an HTTP ingestion gateway when upstream services experience minor hiccups.

Suppose an ingestion service has a thread/goroutine worker pool handling incoming TCP connections. 
- At an ingestion rate of **50,000 requests per second**:
  - If average response time is **1 millisecond**, the server holds **50 concurrent open connections** in memory ($50,000 \times 0.001$).
  - If a machine learning model inference service slows down slightly—say from 15ms to **60ms** due to a Python garbage collection pause or GPU batching queue—the number of concurrent in-flight connections surges from 50 to **3,000 concurrent sockets** ($50,000 \times 0.060$).
  - If the ML service times out at **250ms**, the server attempts to hold **12,500 active sockets**.

File descriptors, socket memory buffers, and connection pools become instantly saturated. The gateway starts dropping new TCP handshakes (`SYN` packet drops) and returning `502 Bad Gateway` or `504 Gateway Timeout` to legitimate ad exchanges.

### B. Ad Exchange Timeout Budgets and Lost Revenue
Programmatic ad exchanges (SSP / DSP networks) operate under strict real-time bidding (RTB) service level agreements (SLAs). If an ad beacon or click redirect doesn't respond within **100ms to 200ms**, the exchange cuts the connection and drops the request.

If your scoring engine takes 120ms to evaluate an anomaly model:
1. The ad exchange drops the event.
2. The advertiser’s attribution system never records the click.
3. The publisher loses monetization credit for legitimate users.
4. **Result:** In an attempt to prevent paying for 10% fraudulent traffic, the platform crashes its own servers and loses 100% of its legitimate revenue.

---

## 3. The Asynchronous Event Pipeline Solution

The core architectural principle of ClickGuard is: **Ingestion availability is sacred. Scoring must never block the ingestion path.**

```
                     CLICKGUARD DECOUPLED ASYNCHRONOUS PIPELINE
     Client
        │
        │ 1. POST /v1/events (Click)
        ▼
   ┌────────────────────────────────────────────────────────┐
   │  Go HTTP Ingestion Gateway                             │
   │  - Syntax validation & timestamp sanity check          │
   │  - Idempotency key deduplication (Redis SETNX)         │
   │  - Backpressure check (Redis XLEN)                     │
   │  - Append payload to Redis Stream (XADD) [ < 0.5 ms ]  │
   └────────────────────────┬───────────────────────────────┘
                            │
                            │ 2. Instant 202 Accepted (Latency < 1 ms)
                            ▼
                         Client

═══════════════════════════════════════════════════════════════════════════════
                      ASYNCHRONOUS CONSUMER WORKSPACE
═══════════════════════════════════════════════════════════════════════════════

   ┌────────────────────────────────────────────────────────┐
   │  Redis Streams Buffer                                  │
   │  Queue Depth: 50,000 items | Retention: RAM / Bounded  │
   └────────────────────────┬───────────────────────────────┘
                            │ XREADGROUP (Consumer Groups)
                            ▼
   ┌────────────────────────────────────────────────────────┐
   │  Go Consumer & Feature Aggregator                      │
   │  - Fetch short-window features from Redis cache        │
   │  - Evaluate deterministic rules (1.5 µs / click)       │
   └────────────────────────┬───────────────────────────────┘
                            │ Batch Request (150ms timeout + Circuit Breaker)
                            ▼
   ┌────────────────────────────────────────────────────────┐
   │  Python FastAPI ML Anomaly Service                     │
   │  - Isolation Forest & Calibrated Score                 │
   │  - Fallback to rule-only scoring if timeout trips      │
   └────────────────────────┬───────────────────────────────┘
                            │ Enriched Scored Clicks
                            ▼
   ┌────────────────────────────────────────────────────────┐
   │  ClickHouse Columnar OLAP                              │
   │  - Dual-condition batch flush (5,000 rows or 1 sec)    │
   │  - Materialized views update hourly fraud rollups      │
   │  - ReplacingMergeTree guarantees idempotent replay     │
   └────────────────────────────────────────────────────────┘
```

### The Invariants of this Architecture:
1. **Sub-Millisecond Ingestion Response:** Ingestion consists of only three operations: JSON unmarshal, an atomic Redis `SETNX` (for deduplication), and an in-memory `XADD` to Redis Streams. The client receives `200 OK / 202 Accepted` in **0.48 milliseconds** (p50).
2. **Deterministic Backpressure:** The ingestion layer inspects `XLEN clickguard:events:stream`. If downstream consumers crash and the queue depth exceeds `250,000` items, the ingestion gateway immediately sheds load by returning `429 Too Many Requests` with a `Retry-After: 5` header, protecting Redis memory from out-of-memory (OOM) termination.
3. **Downstream Worker Isolation:** If the machine learning scoring service crashes, runs out of memory, or experiences network degradation, **zero ingestion requests are lost or slowed down**. Consumer workers trip an internal circuit breaker, fall back to high-confidence deterministic rules, and continue draining the queue.

---

## 4. How Digital Advertising Actually Works: The Credit Clawback Model

Engineers unfamiliar with ad-tech often ask:
*“If you don't block the click synchronously at the HTTP gateway, didn't the fraudster already steal the ad budget?”*

The answer lies in understanding **Attribution Windows** and **Financial Reconciliation**.

### A. The Reality of Attribution Windows
In programmatic advertising, a click does not instantly bill an advertiser or pay out an affiliate.
- When a user clicks an ad for an e-commerce product, mobile game, or SaaS application, the conversion (app install, purchase, lead signup) takes place anywhere from **5 minutes to 30 days later** (the standard 7-day or 30-day click-through attribution window).
- An invalid click only damages an advertiser if the attribution platform credits an eventual install/conversion to that invalid click.

### B. Near-Real-Time Disqualification
Because the ClickGuard consumer processes events within **100ms to 800ms** of ingestion:
1. The click is ingested at $t = 0.000\text{s}$.
2. The consumer enriches features, runs rules, scores the ML anomaly model, and marks the click as `is_fraud = 1`, `fraud_reason = "click_injection"` at $t = 0.350\text{s}$.
3. The attribution engine queries ClickHouse or receives the scored stream and flags the click as ineligible for conversion attribution.
4. When the fraudulent bot completes the fake app install at $t = 45.000\text{s}$, the attribution platform matches the install against the click record, sees `is_fraud = 1`, and **disqualifies the payout**.

### C. Credit Clawbacks and Materialized View Reconciliation
Even in Cost-Per-Click (CPC) campaigns where advertisers pay per click:
- Financial settlement in ad exchanges does not occur in real time; it operates on **daily or monthly billing cycles**.
- The ClickGuard Reporting API queries ClickHouse materialized views (`hourly_campaign_quality_mv`):
  ```sql
  SELECT
      campaign_id,
      sum(valid_clicks) AS billable_clicks,
      sum(invalid_clicks) AS non_billable_clicks,
      sum(click_cost_total) - sumIf(click_cost, is_fraud = 1) AS net_advertiser_spend
  FROM clickguard.hourly_campaign_quality
  WHERE campaign_id = 'camp-90210' AND hour >= now() - INTERVAL 30 DAY
  GROUP BY campaign_id;
  ```
- Any clicks verified as fraudulent (by rules, ML anomaly scoring, or subsequent human analyst reviews) are automatically deducted from publisher payouts and credited back to advertiser balances before invoicing.

---

## 5. Architectural Comparison Matrix

| Architectural Trait | Synchronous Inline Scoring | Asynchronous Stream Pipeline (ClickGuard) |
| :--- | :--- | :--- |
| **Ingestion Latency (p99)** | 150ms – 500ms+ | **2.68 ms** |
| **Peak Throughput** | ~2,500 – 5,000 req/s | **68,000+ req/s** (Single) / **438,000+ req/s** (Batch) |
| **Failure Mode** | Cascading failure: ML outage halts all ingestion. | Fault-isolated: ML outage triggers rule fallback; 0 events dropped. |
| **Scaling Dynamics** | Compute-heavy and I/O-heavy processes tightly coupled. | I/O-bound edge scaled independently from CPU-bound ML scoring. |
| **Data Integrity** | High risk of lost events during traffic surges. | Guaranteed at-least-once delivery with replay recovery. |
| **Ad-Tech Compatibility**| Violates real-time auction latency budgets (<100ms). | Fully compliant with RTB and conversion attribution windows. |

---

## Conclusion

In high-throughput event processing, decoupling ingestion from evaluation is not a performance optimization—it is an architectural survival requirement. By buffering raw telemetry into high-performance streams and performing multi-layer fraud scoring asynchronously, ClickGuard achieves 68,000+ events/sec throughput with sub-millisecond client latencies while maintaining strict fraud detection accuracy and zero data loss.
