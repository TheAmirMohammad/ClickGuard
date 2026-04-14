# ADR 0004: At-Least-Once Delivery with Idempotent Writes

## Status
Accepted

## Context
In distributed event pipelines, achieving true distributed "exactly-once" delivery across multiple heterogeneous systems (HTTP clients, message buffers, and analytical databases) requires complex two-phase commits (2PC) or distributed transaction coordinators that impose severe throughput penalties and vulnerability to coordinator failures.

We had to decide between:
1. Distributed 2PC / Exactly-Once processing.
2. At-Least-Once delivery paired with end-to-end idempotent writes.

## Decision
We chose **At-Least-Once delivery with Idempotent Ingestion and Deduplicating Storage**.

### Rationale
1. **Performance & Scalability:** At-least-once processing requires no distributed locks across the ingestion gateway, Redis, and ClickHouse. Each stage operates asynchronously at maximum throughput.
2. **Ingestion Idempotency via Redis:**
   - Every incoming event includes an `event_id` (or client idempotency key).
   - Ingestion validates uniqueness using atomic Redis `SET event:dedupe:<id> 1 EX 86400 NX`.
   - Duplicate submissions within the 24-hour deduplication window are acknowledged with `200 OK (status: duplicate_dropped)` without re-enqueueing to Redis Streams.
3. **Stream Acknowledgment Post-Persistence:**
   - Go consumers read messages via `XREADGROUP`.
   - Messages are acknowledged via `XACK` **only after** the ClickHouse batch insert transaction successfully commits.
   - If a consumer crashes before `XACK`, remaining consumer instances claim pending entries via `XAUTOCLAIM` after a 30-second visibility timeout and replay the processing.
4. **ClickHouse ReplacingMergeTree & Deduping:**
   - In the event of consumer replay, duplicate inserts into ClickHouse `scored_clicks` (keyed by `click_id`) and `analyst_reviews` are collapsed by the `ReplacingMergeTree` engine.

## Consequences
- **Positive:**
  - Zero lost events across unexpected worker or database restarts.
  - Predictable recovery mechanisms during outages.
  - High ingestion throughput without distributed locking overhead.
- **Negative / Trade-offs:**
  - ClickHouse `ReplacingMergeTree` merges asynchronously in the background. Analytical queries that require absolute real-time uniqueness must query with `FINAL` or deduplicate by `click_id` in CTEs if background merges haven't completed.
