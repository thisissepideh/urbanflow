"""
UrbanFlow - Spark Structured Streaming job (schema v2).

Kafka -> (1) raw Parquet in HDFS (bronze)
      -> parse -> enrich/validate against Tehran_Streets_By_District
            invalid -> HDFS rejected/ + reject counters in ClickHouse
            valid   -> dedup (event_id + watermark) -> ClickHouse traffic_events
                                                    -> 1-min window aggregates -> ClickHouse traffic_aggregates_1min
"""
import os
import time
import urllib.error
import urllib.parse
import urllib.request

from pyspark.sql import SparkSession, functions as F, types as T

KAFKA = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "traffic-events")
HDFS = os.getenv("HDFS_BASE", "hdfs://namenode:9000/urbanflow")
CH_URL = os.getenv("CH_URL", "http://clickhouse:8123")
CH_USER = os.getenv("CH_USER", "urban")
CH_PASSWORD = os.getenv("CH_PASSWORD", "urban123")
CH_DB = os.getenv("CH_DB", "urbanflow")
STREETS_CSV = os.getenv("STREETS_CSV", "/opt/app/data/Tehran_Streets_By_District.csv")
STARTING = os.getenv("STARTING_OFFSETS", "earliest")
WATERMARK = "2 minutes"
TRIGGER = "30 seconds"

# Validation limits (keep in sync with docs/schema.md)
MAX_SPEED, MAX_VEHICLES, MAX_PRECIP = 200.0, 2000, 200.0
TEMP_RANGE = (-50.0, 60.0)
WEATHERS = ["Sunny", "Cloudy", "Rainy", "Snowy"]

spark = (SparkSession.builder.appName("urbanflow-stream")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "4")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# All fields are read as STRING on purpose: a bad value ("fast", "2026-13-45") must not null the whole row.
# We cast explicitly afterwards; a failed cast gives NULL which the validation rules then reject.
FIELDS = ["event_id", "event_time", "city", "region_id", "region_name", "street_id", "street_name",
          "vehicle_count", "average_speed", "traffic_density", "occupancy", "weather",
          "temperature", "precipitation"]
SCHEMA = T.StructType([T.StructField(f, T.StringType()) for f in FIELDS])
c = F.col


# ----------------------------------------------------------------------------- ClickHouse helper
def ch_insert(table, json_lines, retries=3):
    """INSERT rows (JSONEachRow strings) through the ClickHouse HTTP interface."""
    if not json_lines:
        return
    q = urllib.parse.urlencode({
        "query": f"INSERT INTO {CH_DB}.{table} FORMAT JSONEachRow",
        "date_time_input_format": "best_effort",
        "input_format_skip_unknown_fields": "1",
    })
    body = "\n".join(json_lines).encode("utf-8")
    for attempt in range(1, retries + 1):
        try:
            req = urllib.request.Request(f"{CH_URL}/?{q}", data=body, method="POST")
            req.add_header("X-ClickHouse-User", CH_USER)
            req.add_header("X-ClickHouse-Key", CH_PASSWORD)
            urllib.request.urlopen(req, timeout=60).read()
            return
        except urllib.error.HTTPError as e:
            detail = e.read().decode("utf-8", "replace")[:600]
            print(f"[ch_insert] {table} attempt {attempt} failed: HTTP {e.code}: {detail}", flush=True)
            print(f"[ch_insert] sample row: {json_lines[0][:400]}", flush=True)
            if attempt == retries:
                raise
            time.sleep(2 * attempt)
        except Exception as e:
            print(f"[ch_insert] {table} attempt {attempt} failed: {e}", flush=True)
            if attempt == retries:
                raise
            time.sleep(2 * attempt)


# ----------------------------------------------------------------------------- 1) Kafka source + raw sink
kafka_df = (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA)
            .option("subscribe", TOPIC)
            .option("startingOffsets", STARTING)
            .option("failOnDataLoss", "false")
            .option("maxOffsetsPerTrigger", 20000)
            .load())

raw = (kafka_df.select(
            F.col("key").cast("string").alias("kafka_key"),
            F.col("value").cast("string").alias("payload"),
            F.col("topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"))
       .withColumn("event_date", F.to_date("kafka_timestamp"))
       .withColumn("hour", F.date_format("kafka_timestamp", "HH")))

# Bronze: untouched payload + Kafka metadata, partitioned by event_date/hour (coalesce(1) = fewer small files)
q_raw = (raw.coalesce(1).writeStream.format("parquet")
         .option("path", f"{HDFS}/bronze/traffic_events")
         .option("checkpointLocation", f"{HDFS}/checkpoints/hdfs_raw")
         .partitionBy("event_date", "hour")
         .trigger(processingTime=TRIGGER)
         .queryName("raw_to_hdfs")
         .start())

# ----------------------------------------------------------------------------- 2) parse + typed columns
parsed = raw.withColumn("j", F.from_json("payload", SCHEMA))
typed = parsed.select(
    "payload", "kafka_partition", "kafka_offset", "kafka_timestamp", "event_date",
    F.col("j.event_id").alias("event_id"),
    F.col("j.event_time").cast("timestamp").alias("event_ts"),
    F.col("j.city").alias("city"),
    F.col("j.region_id").cast("int").alias("region_id"),
    F.col("j.region_name").alias("region_name"),
    F.col("j.street_id").cast("long").alias("street_id"),
    F.col("j.street_name").alias("street_name"),
    F.col("j.vehicle_count").cast("long").alias("vehicle_count"),
    F.col("j.average_speed").cast("double").alias("average_speed"),
    F.col("j.traffic_density").cast("double").alias("traffic_density"),
    F.col("j.occupancy").cast("double").alias("occupancy"),
    F.col("j.weather").alias("weather"),
    F.col("j.temperature").cast("double").alias("temperature"),
    F.col("j.precipitation").cast("double").alias("precipitation"),
)

# ----------------------------------------------------------------------------- 3) reference data (Tehran_Streets_By_District.csv)
# The key of the file is (street_id, district_id): one street can run through several districts.
ref = (spark.read.option("header", True).csv(STREETS_CSV)
       .select(c("street_id").cast("long").alias("street_id"),
               c("district_id").cast("int").alias("district_id"),
               c("district_name"), c("street_name"),
               c("free_flow_speed").cast("double").alias("free_flow_speed"),
               c("road_capacity").cast("long").alias("road_capacity")))

pair_dim = ref.select(c("street_id").alias("p_street_id"), c("district_id").alias("p_district_id"),
                      c("street_name").alias("p_street_name"), "free_flow_speed", "road_capacity")
region_dim = ref.select(c("district_id").alias("r_district_id"), c("district_name").alias("r_region_name")).dropDuplicates()
street_dim = ref.select(c("street_id").alias("s_street_id"), c("street_name").alias("s_street_name")).dropDuplicates(["s_street_id"])

joined = (typed
          .join(F.broadcast(region_dim), typed.region_id == region_dim.r_district_id, "left")
          .join(F.broadcast(street_dim), typed.street_id == street_dim.s_street_id, "left")
          .join(F.broadcast(pair_dim), (typed.street_id == pair_dim.p_street_id) & (typed.region_id == pair_dim.p_district_id), "left"))


# ----------------------------------------------------------------------------- 4) validation
def bad(cond, code):
    return F.when(cond, F.lit(code))

region_ok = c("r_district_id").isNotNull()
street_ok = c("s_street_id").isNotNull()
reasons = [
    bad(c("event_id").isNull() | (F.trim(c("event_id")) == ""), "null_event_id"),
    bad(c("event_id").isNotNull() & (F.trim(c("event_id")) != "") & ~c("event_id").rlike("^evt_[0-9a-f]{16}$"), "bad_event_id_format"),
    bad(c("event_ts").isNull(), "bad_event_time"),
    bad(c("city").isNull() | (F.trim(c("city")) == ""), "missing_city"),
    # region group: region_id and region_name must agree with the reference file
    bad(~region_ok, "bad_region_id"),
    bad(region_ok & (c("region_name").isNull() | (F.trim(c("region_name")) != c("r_region_name"))), "bad_region_name"),
    # street group: street_id and street_name must agree with the reference file
    bad(~street_ok, "bad_street_id"),
    bad(street_ok & (c("street_name").isNull() | (F.trim(c("street_name")) != c("s_street_name"))), "bad_street_name"),
    bad(region_ok & street_ok & c("p_street_id").isNull(), "street_not_in_region"),
    bad(c("vehicle_count").isNull() | ~c("vehicle_count").between(0, MAX_VEHICLES), "bad_vehicle_count"),
    bad(c("average_speed").isNull() | ~c("average_speed").between(0, MAX_SPEED), "bad_average_speed"),
    bad(c("traffic_density").isNull() | ~c("traffic_density").between(0, 1), "bad_traffic_density"),
    bad(c("occupancy").isNull() | ~c("occupancy").between(0, 1), "bad_occupancy"),
    bad(c("weather").isNull() | ~c("weather").isin(*WEATHERS), "bad_weather"),
    bad(c("temperature").isNull() | ~c("temperature").between(*TEMP_RANGE), "bad_temperature"),
    bad(c("precipitation").isNull() | ~c("precipitation").between(0, MAX_PRECIP), "bad_precipitation"),
    # weather / temperature / precipitation must be physically consistent
    bad(c("weather").isin(*WEATHERS) & c("temperature").isNotNull() & c("precipitation").isNotNull() & (
            ((c("weather") == "Sunny") & (c("precipitation") > 0)) |
            ((c("weather") == "Cloudy") & (c("precipitation") >= 1)) |
            ((c("weather") == "Rainy") & ((c("precipitation") <= 0) | (c("temperature") <= 0))) |
            ((c("weather") == "Snowy") & ((c("precipitation") <= 0) | (c("temperature") > 2)))),
        "weather_inconsistent"),
]
checked = joined.withColumn("reject_reason", F.concat_ws(",", *reasons))   # concat_ws skips NULLs -> "" if valid

valid = checked.filter(c("reject_reason") == "")
invalid = checked.filter(c("reject_reason") != "")

# ----------------------------------------------------------------------------- 5) rejected sink (HDFS + counters)
rejected = invalid.select("payload", "reject_reason", "kafka_partition", "kafka_offset",
                          "kafka_timestamp", "event_date", F.current_timestamp().alias("rejected_at"))


def write_rejected(batch_df, batch_id):
    if batch_df.isEmpty():
        return
    batch_df.persist()
    batch_df.coalesce(1).write.mode("append").partitionBy("event_date").parquet(f"{HDFS}/rejected/invalid_events")
    total = batch_df.count()
    counts = (batch_df.select(F.explode(F.split("reject_reason", ",")).alias("reason"))
              .groupBy("reason").count().collect())
    now = time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime())
    rows = [f'{{"ts":"{now}","reason":"{r["reason"]}","cnt":{r["count"]}}}' for r in counts]
    rows.append(f'{{"ts":"{now}","reason":"__records__","cnt":{total}}}')   # number of rejected RECORDS (a record may have several reasons)
    ch_insert("pipeline_rejects", rows)
    batch_df.unpersist()


q_rej = (rejected.writeStream.foreachBatch(write_rejected)
         .option("checkpointLocation", f"{HDFS}/checkpoints/hdfs_rejected")
         .trigger(processingTime=TRIGGER).queryName("rejected").start())


# ----------------------------------------------------------------------------- 6) dedup + processed events -> ClickHouse
def dedup(df):
    # event_ts is part of the key so Spark can drop old state via the watermark (duplicates share the same event_time)
    return df.withWatermark("event_ts", WATERMARK).dropDuplicates(["event_id", "event_ts"])


events = dedup(valid).select(
    "event_id", c("event_ts").alias("event_time"), "city", "region_id",
    c("r_region_name").alias("region_name"),
    "street_id", c("p_street_name").alias("street_name"),
    "vehicle_count", "average_speed", "traffic_density", "occupancy",
    "weather", "temperature", "precipitation", "free_flow_speed", "road_capacity",
    (c("free_flow_speed") - c("average_speed")).alias("speed_drop"),
    (c("vehicle_count") / c("road_capacity")).alias("congestion_ratio"),
    "kafka_partition", "kafka_offset")


def write_events(batch_df, batch_id):
    rows = batch_df.withColumn("ingest_time", F.current_timestamp()).toJSON().collect()
    ch_insert("traffic_events", rows)


q_events = (events.writeStream.foreachBatch(write_events)
            .option("checkpointLocation", f"{HDFS}/checkpoints/clickhouse_events")
            .trigger(processingTime=TRIGGER).queryName("events_to_clickhouse").start())

# ----------------------------------------------------------------------------- 7) 1-minute window aggregation
agg = (dedup(valid)
       .groupBy(F.window("event_ts", "1 minute").alias("w"), "street_id", "region_id")
       .agg(F.sum("vehicle_count").alias("vehicle_count_sum"),
            F.avg("vehicle_count").alias("avg_vehicle_count"),
            F.avg("average_speed").alias("avg_speed"),
            F.avg("traffic_density").alias("avg_density"),
            F.max("traffic_density").alias("max_density"),
            F.count("*").alias("event_count")))

agg_out = (agg
           .join(F.broadcast(pair_dim), (agg.street_id == pair_dim.p_street_id) & (agg.region_id == pair_dim.p_district_id), "left")
           .join(F.broadcast(region_dim), agg.region_id == region_dim.r_district_id, "left")
           .select(c("w.start").alias("window_start"), c("w.end").alias("window_end"),
                   "street_id", c("p_street_name").alias("street_name"),
                   "region_id", c("r_region_name").alias("region_name"),
                   "vehicle_count_sum", "avg_vehicle_count", "avg_speed", "avg_density", "max_density",
                   "event_count", "free_flow_speed", "road_capacity",
                   (c("free_flow_speed") - c("avg_speed")).alias("speed_drop"),
                   (c("avg_vehicle_count") / c("road_capacity")).alias("traffic_intensity")))


def write_aggregates(batch_df, batch_id):
    rows = (batch_df.withColumn("version", F.expr("unix_millis(current_timestamp())"))
            .toJSON().collect())
    ch_insert("traffic_aggregates_1min", rows)


# append mode: a window is emitted once, after the watermark passes its end (~1 min window + 2 min watermark delay)
q_agg = (agg_out.writeStream.outputMode("append").foreachBatch(write_aggregates)
         .option("checkpointLocation", f"{HDFS}/checkpoints/clickhouse_aggregates")
         .trigger(processingTime=TRIGGER).queryName("aggregates_to_clickhouse").start())

spark.streams.awaitAnyTermination()
