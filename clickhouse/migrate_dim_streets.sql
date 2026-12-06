-- Run once on an existing ClickHouse volume (schema v2 -> v2.1): renames dim_streets columns
-- district_* -> region_* and re-keys by (street_id, region_id). Then run `make load-dim`.
DROP TABLE IF EXISTS urbanflow.dim_streets;
CREATE TABLE urbanflow.dim_streets
(
    street_id       UInt32,
    street_name     String,
    region_id       UInt16,
    region_name     String,
    free_flow_speed Float32,
    road_capacity   UInt32
)
ENGINE = ReplacingMergeTree
ORDER BY (street_id, region_id);
