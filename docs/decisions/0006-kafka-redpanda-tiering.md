# ADR 0006: Kafka and Redpanda Tiering for Multi-Terabyte Scale

## Status
Accepted

## Context
In ADR 0001, we selected Redis Streams as the default lightweight buffer for sub-millisecond append latency and consolidated local developer ergonomics. However, for multi-terabyte daily traffic volumes (>1 billion events/day) or extended downstream ClickHouse maintenance windows (>12 hours), buffering event streams entirely in RAM risks memory exhaustion or forces aggressive `MAXLEN` drops.

We needed a scalable tiering architecture that enables transparent switching between Redis Streams and Apache Kafka or Redpanda without rewriting ingestion or consumer logic.

## Decision
We implemented a **Pluggable Stream Interface** (`StreamProducer` and `StreamConsumer`) supporting both **Redis Streams** and **Kafka / Redpanda**:
1. **Configurable Driver:** Controlled via `STREAM_DRIVER=redis` (default) or `STREAM_DRIVER=kafka` / `redpanda`.
2. **Partitioned Ingestion:** When Kafka is active, events are partitioned by `CampaignID` or `DeviceID` via hash balancing, guaranteeing strict in-order processing per campaign/device across partition consumers.
3. **Consumer Groups & At-Least-Once Commits:** The Kafka consumer reader participates in consumer group rebalances, fetches batches up to 500 messages, and explicitly commits offsets only after ClickHouse batch inserts commit.
4. **Redpanda Integration:** Docker Compose includes Redpanda as a drop-in C++ Kafka-compatible engine, providing high-throughput persistent disk storage with low memory footprints.

## Consequences
- **Positive:**
  - Unlimited disk-backed retention for multi-terabyte event streams.
  - Seamless migration between Redis Streams and Kafka/Redpanda via environment variables.
  - Zero changes to core fraud scoring logic or ClickHouse batching.
- **Negative / Trade-offs:**
  - Kafka consumer group rebalances introduce temporary partition reassignment pauses during worker scaling.
