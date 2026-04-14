# ADR 0002: ClickHouse for OLAP Storage and Materialized Views

## Status
Accepted

## Context
ClickGuard must store hundreds of millions of raw impressions and scored click events while serving low-latency ad-hoc analytical queries to campaign managers (e.g., breakdown of valid vs. invalid traffic per campaign, placement, and hour, with fraud reason distributions).

Relational OLTP databases (such as PostgreSQL or MySQL) struggle with multi-column aggregations across billions of rows and degrade significantly during high-concurrency analytical filtering. Dedicated search engines like Elasticsearch carry high indexing overhead and excessive memory utilization for numeric aggregations.

## Decision
We chose **ClickHouse** as the analytical data warehouse, utilizing `MergeTree` engines for raw event logs, `ReplacingMergeTree` for idempotent scored events and analyst reviews, and `Materialized Views` targeting `SummingMergeTree` engines for pre-aggregated hourly quality metrics.

### Rationale
1. **Columnar Compression:** Event telemetry (timestamps, IP addresses, campaign IDs, user agents) exhibits high redundancy. ClickHouse columnar compression (LZ4/ZSTD) achieves 4x–8x storage reduction compared to row-oriented databases.
2. **Aggregating & Summing Materialized Views:** By updating hourly rollups incrementally at insert time, client reporting queries (`GET /v1/campaigns/{id}/quality`) execute against pre-computed aggregates in < 5ms without scanning raw event partitions.
3. **Partitioning & Pruning:** Partitioning tables by month (`toYYYYMM(timestamp)`) and ordering by `(campaign_id, timestamp)` aligns physical disk layout with query patterns, enabling index-range skipping.
4. **ReplacingMergeTree for Deduplication:** Enables idempotent writes: if a consumer replays a batch due to network interruption, ClickHouse resolves duplicate `click_id` records during background merges.

## Consequences
- **Positive:**
  - Sub-second analytical queries across massive event volumes.
  - Predictable CPU and disk usage under read-heavy reporting load.
  - Materialized views decouple reporting API performance from raw event volume.
- **Negative / Trade-offs:**
  - ClickHouse is not suitable for single-row transactional mutations or small single-event inserts; clients must buffer and batch inserts (5,000+ rows) to prevent "too many parts" errors.
