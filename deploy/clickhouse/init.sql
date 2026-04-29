-- ClickGuard OLAP & Materialized Views Schema Initialization

CREATE DATABASE IF NOT EXISTS clickguard;

-- 1. Raw Impressions
CREATE TABLE IF NOT EXISTS clickguard.raw_impressions (
    event_id String,
    campaign_id LowCardinality(String),
    placement_id LowCardinality(String),
    publisher_id LowCardinality(String),
    device_id String,
    ip String,
    user_agent String,
    timestamp DateTime64(3, 'UTC'),
    created_at DateTime DEFAULT now()
) ENGINE = MergeTree()
PARTITION BY toYYYYMM(timestamp)
ORDER BY (campaign_id, placement_id, timestamp, event_id)
SETTINGS index_granularity = 8192;

-- 2. Raw Clicks
CREATE TABLE IF NOT EXISTS clickguard.raw_clicks (
    event_id String,
    impression_id String,
    campaign_id LowCardinality(String),
    placement_id LowCardinality(String),
    publisher_id LowCardinality(String),
    device_id String,
    ip String,
    user_agent String,
    click_cost Float64,
    touch_pressure Float32 DEFAULT 0.0,
    trajectory_curvature Float32 DEFAULT 0.0,
    gyro_variance Float32 DEFAULT 0.0,
    is_emulator UInt8 DEFAULT 0,
    timestamp DateTime64(3, 'UTC'),
    created_at DateTime DEFAULT now()
) ENGINE = MergeTree()
PARTITION BY toYYYYMM(timestamp)
ORDER BY (campaign_id, placement_id, timestamp, event_id)
SETTINGS index_granularity = 8192;

-- 3. Scored Clicks (Idempotent ReplacingMergeTree)
CREATE TABLE IF NOT EXISTS clickguard.scored_clicks (
    click_id String,
    impression_id String,
    campaign_id LowCardinality(String),
    placement_id LowCardinality(String),
    publisher_id LowCardinality(String),
    device_id String,
    ip String,
    user_agent String,
    click_cost Float64,
    timestamp DateTime64(3, 'UTC'),
    click_to_impression_ms Int64,
    touch_pressure Float32 DEFAULT 0.0,
    trajectory_curvature Float32 DEFAULT 0.0,
    gyro_variance Float32 DEFAULT 0.0,
    is_emulator UInt8 DEFAULT 0,
    is_fraud UInt8,
    fraud_score Float32,
    fraud_reason LowCardinality(String),
    rule_triggered LowCardinality(String),
    ml_score Float32,
    evaluated_at DateTime64(3, 'UTC'),
    is_fraud_ground_truth UInt8,
    fraud_type_ground_truth LowCardinality(String)
) ENGINE = ReplacingMergeTree(evaluated_at)
PARTITION BY toYYYYMM(timestamp)
ORDER BY (campaign_id, placement_id, timestamp, click_id)
SETTINGS index_granularity = 8192;

-- 4. Analyst Reviews (Feedback Loop Ground Truth)
CREATE TABLE IF NOT EXISTS clickguard.analyst_reviews (
    click_id String,
    verdict LowCardinality(String),
    fraud_reason LowCardinality(String),
    reviewer LowCardinality(String),
    notes String,
    reviewed_at DateTime64(3, 'UTC')
) ENGINE = ReplacingMergeTree(reviewed_at)
ORDER BY (click_id, reviewed_at);

-- 5. Aggregated Hourly Campaign Quality Table
CREATE TABLE IF NOT EXISTS clickguard.hourly_campaign_quality (
    hour DateTime,
    campaign_id LowCardinality(String),
    total_clicks UInt64,
    valid_clicks UInt64,
    invalid_clicks UInt64,
    click_cost_total Float64,
    fraud_click_injection UInt64,
    fraud_orphan_click UInt64,
    fraud_device_velocity UInt64,
    fraud_ip_velocity UInt64,
    fraud_bot_user_agent UInt64,
    fraud_datacenter_ip UInt64,
    fraud_biometric_bot UInt64,
    fraud_emulator UInt64,
    fraud_ml_anomaly UInt64
) ENGINE = SummingMergeTree()
PARTITION BY toYYYYMM(hour)
ORDER BY (campaign_id, hour);

-- Materialized View feeding hourly_campaign_quality from scored_clicks
CREATE MATERIALIZED VIEW IF NOT EXISTS clickguard.hourly_campaign_quality_mv
TO clickguard.hourly_campaign_quality AS
SELECT
    toStartOfHour(timestamp) AS hour,
    campaign_id,
    count() AS total_clicks,
    countIf(is_fraud = 0) AS valid_clicks,
    countIf(is_fraud = 1) AS invalid_clicks,
    sum(click_cost) AS click_cost_total,
    countIf(fraud_reason = 'click_injection') AS fraud_click_injection,
    countIf(fraud_reason = 'orphan_click') AS fraud_orphan_click,
    countIf(fraud_reason = 'device_velocity') AS fraud_device_velocity,
    countIf(fraud_reason = 'ip_velocity') AS fraud_ip_velocity,
    countIf(fraud_reason = 'bot_user_agent') AS fraud_bot_user_agent,
    countIf(fraud_reason = 'datacenter_ip') AS fraud_datacenter_ip,
    countIf(fraud_reason = 'biometric_bot') AS fraud_biometric_bot,
    countIf(fraud_reason = 'emulator') AS fraud_emulator,
    countIf(fraud_reason = 'ml_anomaly') AS fraud_ml_anomaly
FROM clickguard.scored_clicks
GROUP BY hour, campaign_id;

-- 6. Aggregated Hourly Placement Quality Table
CREATE TABLE IF NOT EXISTS clickguard.hourly_placement_quality (
    hour DateTime,
    campaign_id LowCardinality(String),
    placement_id LowCardinality(String),
    total_clicks UInt64,
    invalid_clicks UInt64
) ENGINE = SummingMergeTree()
PARTITION BY toYYYYMM(hour)
ORDER BY (campaign_id, placement_id, hour);

-- Materialized View feeding hourly_placement_quality from scored_clicks
CREATE MATERIALIZED VIEW IF NOT EXISTS clickguard.hourly_placement_quality_mv
TO clickguard.hourly_placement_quality AS
SELECT
    toStartOfHour(timestamp) AS hour,
    campaign_id,
    placement_id,
    count() AS total_clicks,
    countIf(is_fraud = 1) AS invalid_clicks
FROM clickguard.scored_clicks
GROUP BY hour, campaign_id, placement_id;
