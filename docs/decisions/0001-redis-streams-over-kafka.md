# ADR 0001: Redis Streams over Apache Kafka for Ingestion Buffer

## Status
Accepted

## Context
ClickGuard requires a durable, low-latency message buffer between the public HTTP ingestion service and the downstream fraud scoring and ClickHouse storage workers. In high-volume ad-tech pipelines, ingestion throughput can spike to tens of thousands of requests per second. The buffer must decouple ingestion availability from downstream processing latency while offering consumer group semantics, automatic replay of unacknowledged messages, and sub-millisecond append latency.

We considered two primary candidates:
1. **Apache Kafka / Redpanda**
2. **Redis Streams**

## Decision
We chose **Redis Streams** as the primary event stream buffer for ClickGuard.

### Rationale
1. **Operational Simplicity & Footprint:** Redis Streams is native to Redis 5.0+ and requires zero additional distributed coordination (e.g., ZooKeeper or Raft metadata controllers for smaller single-node or lightweight clusters). It runs comfortably in local environments, CI containers, and single-box deployments with minimal memory overhead (<50MB vs >1GB for Kafka/JVM).
2. **Dual-Role Synergy:** Redis is already required in our architecture as a sub-millisecond short-window feature cache (tracking rolling IP and device click velocities, impression lookup metadata, and deduplication keys via `SETNX`). Reusing Redis for streams consolidates infrastructure dependencies.
3. **Consumer Groups and Pending Entries List (PEL):** Redis Streams provides consumer group primitives (`XREADGROUP`, `XACK`, `XPENDING`, `XAUTOCLAIM`) functionally equivalent to Kafka consumer offsets, allowing scale-out consumer workers and reliable recovery of stuck/crashed worker tasks.
4. **Append Latency:** Redis in-memory append operations (`XADD`) sustain sub-millisecond latencies (p99 < 0.8ms), minimizing HTTP ingestion response times.

## Consequences
- **Positive:**
  - Zero-friction local development (`docker compose up` starts in seconds).
  - Consolidated state store for deduplication, windowed counters, and streaming buffer.
  - Granular queue depth inspection (`XLEN`) for deterministic backpressure shedding.
- **Negative / Trade-offs:**
  - Redis Streams stores messages in RAM; message retention must be bounded with `MAXLEN ~` or periodic pruning to avoid memory exhaustion during extended downstream outages.
  - Multi-gigabyte event backlogs require larger RAM allocations or archival tiering compared to disk-backed Kafka partitions. If sustained backlog retention exceeds physical memory, an enterprise deployment would transition to Kafka.
