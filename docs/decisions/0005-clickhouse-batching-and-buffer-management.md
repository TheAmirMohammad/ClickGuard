# ADR 0005: ClickHouse Batching and Buffer Management

## Status
Accepted

## Context
ClickHouse is a columnar OLAP database engineered for massive sequential block writes. Inserting rows individually or in small batches (< 1,000 rows) causes an anti-pattern known as "too many parts": ClickHouse creates an on-disk part per insert, rapidly exhausting file descriptors and overwhelming background merge threads (`Too many parts in all data parts in table` error).

We needed a resilient batching strategy that balances ingestion latency, memory consumption, and ClickHouse write health.

## Decision
We implemented a **Dual-Condition In-Memory Batch Buffer** in the Go consumer with graceful flush semantics.

### Rationale
1. **Dual Flush Triggers:**
   - **Size Trigger:** As soon as an in-memory buffer reaches `CLICKHOUSE_BATCH_SIZE` (default 5,000 rows), a background worker flushes the batch immediately.
   - **Time Trigger:** A ticker fires every `CLICKHOUSE_FLUSH_INTERVAL_MS` (default 1,000ms). If any unwritten events exist in the buffer, they are flushed regardless of batch size. This guarantees that end-to-end data latency does not exceed 1 second even during low-traffic periods.
2. **Backpressure & Buffer Bounds:**
   - The buffer is protected by a mutex and capped with a bounded channel/slice. If ClickHouse experiences temporary latency spikes, the buffer holds events up to a safe memory limit before slowing stream consumption (`XREADGROUP` pauses).
3. **Atomic Acknowledgment (`XACK`):**
   - The consumer maintains the list of Redis Stream IDs corresponding to the events in the active batch.
   - Only upon successful completion of the ClickHouse batch insert does the consumer issue a bulk `XACK` to Redis.
4. **Graceful Shutdown:**
   - Upon receiving `SIGTERM` or `SIGINT`, the consumer halts stream polling, flushes all remaining items in the buffer to ClickHouse, acks the persisted IDs, and closes database connections cleanly.

## Consequences
- **Positive:**
  - Prevents part explosion in ClickHouse and maintains optimal compression.
  - Guarantees upper bound on event freshness (< 1 second).
  - Clean shutdown ensures zero uncommitted events during rolling deployments.
- **Negative / Trade-offs:**
  - In the event of a hard process kill (`SIGKILL`), un-flushed items in memory will be re-delivered by Redis Streams on consumer restart, resulting in replay and re-insertion into ClickHouse (handled idempotently by `ReplacingMergeTree`).
