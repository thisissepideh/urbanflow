-- ============================================================================
-- Ready-to-use Grafana panel queries (ClickHouse datasource, "Query Type: SQL")
-- Grafana macros: $__timeFilter(col), $__fromTime, $__toTime, $__timeInterval(col)
-- NOTE: traffic_aggregates_1min is ReplacingMergeTree -> use FINAL
-- ============================================================================

-- ===== DASHBOARD 1: Traffic Monitoring =====

-- Stat: total vehicles in selected range
SELECT sum(vehicle_count_sum) AS vehicles
FROM urbanflow.traffic_aggregates_1min FINAL
WHERE $__timeFilter(window_start);

-- Stat/Gauge: city average speed (km/h)
SELECT avg(avg_speed) AS avg_speed_kmh
FROM urbanflow.traffic_aggregates_1min FINAL
WHERE $__timeFilter(window_start);

-- Gauge: average density
SELECT avg(avg_density) AS density
FROM urbanflow.traffic_aggregates_1min FINAL
WHERE $__timeFilter(window_start);

-- Time series: city avg speed and density over time
SELECT $__timeInterval(window_start) AS time,
       avg(avg_speed)   AS avg_speed,
       avg(avg_density) AS avg_density
FROM urbanflow.traffic_aggregates_1min FINAL
WHERE $__timeFilter(window_start)
GROUP BY time ORDER BY time;

-- Time series: vehicles per minute
SELECT $__timeInterval(window_start) AS time, sum(vehicle_count_sum) AS vehicles
FROM urbanflow.traffic_aggregates_1min FINAL
WHERE $__timeFilter(window_start)
GROUP BY time ORDER BY time;

-- Bar chart: compare regions
SELECT region_id, avg(avg_speed) AS avg_speed, avg(avg_density) AS avg_density, sum(vehicle_count_sum) AS vehicles
FROM urbanflow.traffic_aggregates_1min FINAL
WHERE $__timeFilter(window_start)
GROUP BY region_id ORDER BY region_id;

-- Table: most congested streets (top 10)
SELECT street_name, round(avg(avg_density), 2) AS avg_density, round(max(max_density), 2) AS peak_density,
       round(avg(avg_speed), 1) AS avg_speed, round(avg(speed_drop), 1) AS speed_drop_kmh
FROM urbanflow.traffic_aggregates_1min FINAL
WHERE $__timeFilter(window_start)
GROUP BY street_name ORDER BY avg_density DESC LIMIT 10;

-- Live panel straight from events (no aggregation delay): last 5 minutes by street
SELECT street_name, avg(average_speed) AS speed, avg(traffic_density) AS density
FROM urbanflow.traffic_events FINAL
WHERE event_time > now() - INTERVAL 5 MINUTE
GROUP BY street_name ORDER BY density DESC LIMIT 10;

-- ===== DASHBOARD 2 (optional): Traffic Analytics =====

-- Rush hours: average density per hour of day (Tehran time)
SELECT toHour(window_start, 'Asia/Tehran') AS hour, avg(avg_density) AS density, avg(avg_speed) AS speed
FROM urbanflow.traffic_aggregates_1min FINAL
WHERE $__timeFilter(window_start)
GROUP BY hour ORDER BY hour;

-- Weather impact
SELECT weather, round(avg(average_speed), 1) AS avg_speed, round(avg(traffic_density), 2) AS avg_density, count() AS events
FROM urbanflow.traffic_events FINAL
WHERE $__timeFilter(event_time)
GROUP BY weather;

-- ===== DASHBOARD 3: Pipeline Monitoring =====

-- Processing latency (seconds) over time: ingest_time - event_time
SELECT $__timeInterval(ingest_time) AS time,
       avg(dateDiff('millisecond', event_time, ingest_time)) / 1000 AS avg_latency_s,
       quantile(0.95)(dateDiff('millisecond', event_time, ingest_time)) / 1000 AS p95_latency_s
FROM urbanflow.traffic_events
WHERE $__timeFilter(ingest_time)
GROUP BY time ORDER BY time;

-- Valid events per minute
SELECT $__timeInterval(ingest_time) AS time, count() AS valid_events
FROM urbanflow.traffic_events
WHERE $__timeFilter(ingest_time)
GROUP BY time ORDER BY time;

-- Rejected records per minute, by reason
SELECT $__timeInterval(ts) AS time, reason, sum(cnt) AS rejected
FROM urbanflow.pipeline_rejects
WHERE $__timeFilter(ts)
GROUP BY time, reason ORDER BY time;

-- Reject rate (%) = rejected / (rejected + valid)
SELECT round(100 * r / (r + v), 2) AS reject_rate_pct
FROM (SELECT (SELECT sum(cnt) FROM urbanflow.pipeline_rejects WHERE $__timeFilter(ts)) AS r,
             (SELECT count() FROM urbanflow.traffic_events WHERE $__timeFilter(ingest_time)) AS v);
