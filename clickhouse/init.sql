CREATE DATABASE IF NOT EXISTS urbanflow;

-- Reference table = Tehran_Streets_By_District.csv (loaded by `make load-dim`).
-- Key is (street_id, region_id): one street can pass through several regions (districts).
-- The CSV calls them district_id / district_name; the loader maps them to region_id / region_name.
CREATE TABLE IF NOT EXISTS urbanflow.dim_streets
(
    street_id       UInt32,
    street_name     String,
    region_id       UInt16,
    region_name     String,
    free_flow_speed Float32,   -- km/h
    road_capacity   UInt32     -- max vehicles in one 10-second sampling interval
)
ENGINE = ReplacingMergeTree
ORDER BY (street_id, region_id);

-- Valid, deduplicated, enriched events
CREATE TABLE IF NOT EXISTS urbanflow.traffic_events
(
    event_id         String,
    event_time       DateTime64(3, 'UTC'),
    city             LowCardinality(String),
    region_id        UInt16,
    region_name      LowCardinality(String),
    street_id        UInt32,
    street_name      String,
    vehicle_count    UInt32,
    average_speed    Float32,    -- km/h
    traffic_density  Float32,    -- 0..1
    occupancy        Float32,    -- 0..1
    weather          LowCardinality(String),
    temperature      Float32,    -- Celsius
    precipitation    Float32,    -- mm
    free_flow_speed  Float32,    -- km/h (from reference file)
    road_capacity    UInt32,     -- (from reference file; vehicles per 10 s)
    speed_drop       Float32,    -- free_flow_speed - average_speed
    congestion_ratio Float32,    -- vehicle_count / road_capacity
    kafka_partition  Int32,
    kafka_offset     Int64,
    ingest_time      DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(ingest_time)      -- safety net: duplicates collapse on merge
PARTITION BY toYYYYMM(event_time)
ORDER BY (street_id, region_id, event_time, event_id)
TTL toDateTime(event_time) + INTERVAL 90 DAY;

-- 1-minute window aggregates per street (query with FINAL)
CREATE TABLE IF NOT EXISTS urbanflow.traffic_aggregates_1min
(
    window_start      DateTime('UTC'),
    window_end        DateTime('UTC'),
    street_id         UInt32,
    street_name       String,
    region_id         UInt16,
    region_name       LowCardinality(String),
    vehicle_count_sum UInt64,
    avg_vehicle_count Float32,
    avg_speed         Float32,
    avg_density       Float32,
    max_density       Float32,
    event_count       UInt32,
    free_flow_speed   Float32,
    road_capacity     UInt32,
    speed_drop        Float32,
    traffic_intensity Float32,
    version           UInt64
)
ENGINE = ReplacingMergeTree(version)
PARTITION BY toYYYYMM(window_start)
ORDER BY (street_id, region_id, window_start);

-- Rejected-record counters (the records themselves live in HDFS).
-- reason = '__records__' holds the number of rejected RECORDS per batch; other rows count reasons
-- (one record can have several reasons, so reason rows can sum to more than the record count).
CREATE TABLE IF NOT EXISTS urbanflow.pipeline_rejects
(
    ts     DateTime('UTC'),
    reason LowCardinality(String),
    cnt    UInt64
)
ENGINE = MergeTree
ORDER BY ts
TTL ts + INTERVAL 30 DAY;
