"""
Kafka -> Spark Structured Streaming -> SQL Server star warehouse + Parquet

Host path : pipeline/Docker/spark-apps/stream_clean.py
Container : /opt/spark-apps/stream_clean.py

Query 1: cleaned, de-duplicated readings   -> Parquet (events)
Query 2: accepted readings                 -> SQL staging + transactional warehouse load
Query 3: per-machine event-time windows    -> Parquet (aggregates)
"""
import json
import os
import time
import urllib.error
import urllib.request

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType

KAFKA_BOOTSTRAP = "kafka:29092"  # inside the Docker network
TOPIC = "machine_readings"
CHECKPOINT_ROOT = "/opt/spark-checkpoints/pipeline"
PARQUET_ROOT = "/opt/spark-parquet"
WINDOW = "1 day"       # ~1.2 rows per machine per hour in this data -> 1 day
WATERMARK = "1 day"
MAX_OFFSETS = 500      # cap batch size for low RAM
TRIGGER = "5 seconds"

COLUMNS = [
    "timestamp", "machine_id", "temperature", "vibration", "humidity",
    "pressure", "energy_consumption", "machine_status", "anomaly_flag",
    "predicted_remaining_life", "failure_type", "downtime_risk",
    "maintenance_required",
]
SCHEMA = StructType([StructField(c, StringType(), True) for c in COLUMNS])

DOUBLE_COLS = [
    "temperature", "vibration", "humidity", "pressure",
    "energy_consumption", "downtime_risk",
]
INT_COLS = ["machine_id", "machine_status", "anomaly_flag", "predicted_remaining_life"]

# Tokens found in the CSV that mean "no value"
NULL_TOKENS = ["", "null", "nan", "n/a", "err", "sensor_fail", "#value!", "--", "null.0", ".0"]

# Timestamp formats found in the CSV:
#   2025-01-01 00:00:00      (ISO)
#   01-01-2025 12:01 AM      (MONTH-first, 12h)
#   01/01/2025 00:21         (DAY-first, 24h)
TS_FORMATS = ["yyyy-MM-dd HH:mm:ss", "MM-dd-yyyy hh:mm a", "dd/MM/yyyy HH:mm"]

# Sensor spikes injected into the dirty data (e.g. temperature up to ~997, humidity
# up to ~300, negative vibration). Out-of-range values become NULL.
# ASSUMPTION: bounds are generous; tune after EDA.
PLAUSIBLE_RANGES = {
    "temperature": (0, 200),
    "vibration": (0, 200),
    "humidity": (0, 100),
}

FAILURE_TYPES = ["Normal", "Vibration Issue", "Pressure Drop", "Overheating", "Electrical Fault"]
FAILURE_TYPO_FIXES = {"Vibration Isue": "Vibration Issue", "Overheatng": "Overheating"}

EVENT_COLS = [
    "event_time", "machine_id", "temperature", "vibration", "humidity",
    "pressure", "energy_consumption", "machine_status", "anomaly_flag",
    "predicted_remaining_life", "failure_type", "downtime_risk",
    "maintenance_required", "is_anomaly",
]


def _null_if_token(name):
    s = F.trim(F.col(name))
    return F.when(F.lower(s).isin(NULL_TOKENS), F.lit(None).cast("string")).otherwise(s)


def clean(df):
    """Raw string columns (+ optional row_hash) -> typed, cleaned EVENT_COLS."""
    out = df.withColumnRenamed("timestamp", "raw_timestamp")

    for c in ["raw_timestamp", "failure_type", "maintenance_required"] + DOUBLE_COLS + INT_COLS:
        out = out.withColumn(c, _null_if_token(c))

    # Spark 4 runs ANSI mode: plain cast / to_timestamp raise on bad input.
    # try_* variants return NULL instead.
    for c in DOUBLE_COLS:
        out = out.withColumn(c, F.expr(f"try_cast({c} as double)"))
    for c in INT_COLS:
        out = out.withColumn(c, F.expr(f"try_cast(try_cast({c} as double) as int)"))

    for c, (lo, hi) in PLAUSIBLE_RANGES.items():
        out = out.withColumn(c, F.when(F.col(c).between(lo, hi), F.col(c)))

    out = out.withColumn(
        "event_time",
        F.coalesce(*[F.expr(f"try_to_timestamp(raw_timestamp, '{f}')") for f in TS_FORMATS]),
    )

    # 'normal' / 'NORMAL' / ' Normal ' -> 'Normal'; fix typos; unknown values -> NULL
    ft = F.initcap(F.lower(F.col("failure_type")))
    for bad, good in FAILURE_TYPO_FIXES.items():
        ft = F.when(ft == bad, F.lit(good)).otherwise(ft)
    out = out.withColumn(
        "failure_type", F.when(ft.isin(*FAILURE_TYPES), ft).otherwise(F.lit(None).cast("string"))
    )

    # yes/no/True/False/1/0 -> 1/0
    m = F.lower(F.col("maintenance_required"))
    out = out.withColumn(
        "maintenance_required",
        F.when(m.isin("yes", "true", "1", "1.0"), F.lit(1))
         .when(m.isin("no", "false", "0", "0.0"), F.lit(0))
         .otherwise(F.lit(None).cast("int")),
    )

    # ASSUMPTION: anomaly = source flag is 1 OR a named fault type is present.
    out = out.withColumn(
        "is_anomaly",
        F.coalesce(F.col("anomaly_flag") == 1, F.lit(False))
        | F.coalesce(F.col("failure_type") != "Normal", F.lit(False)),
    )
    # Deterministic GUID from the cleaned row makes Spark retries idempotent in SQL.
    event_hash = F.sha2(F.to_json(F.struct(*[F.col(c) for c in EVENT_COLS])), 256)
    out = out.withColumn(
        "event_id",
        F.concat(
            F.substring(event_hash, 1, 8), F.lit("-"),
            F.substring(event_hash, 9, 4), F.lit("-"),
            F.substring(event_hash, 13, 4), F.lit("-"),
            F.substring(event_hash, 17, 4), F.lit("-"),
            F.substring(event_hash, 21, 12),
        ),
    )
    return out.select(EVENT_COLS + ["event_id"])


def aggregate(df):
    """Per-machine event-time window metrics. df must carry a watermark when streaming."""
    return (
        df.filter(F.col("event_time").isNotNull() & F.col("machine_id").isNotNull())
        .groupBy(F.window("event_time", WINDOW), "machine_id")
        .agg(
            F.avg("temperature").alias("avg_temperature"),
            F.avg("vibration").alias("avg_vibration"),
            F.avg("humidity").alias("avg_humidity"),
            F.avg("pressure").alias("avg_pressure"),
            F.count(F.lit(1)).cast("int").alias("reading_count"),
            F.sum(F.col("is_anomaly").cast("int")).cast("int").alias("anomaly_count"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "machine_id", "avg_temperature", "avg_vibration", "avg_humidity",
            "avg_pressure", "reading_count", "anomaly_count",
        )
    )


def read_clean_stream(spark, starting_offsets="earliest"):
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", starting_offsets)
        .option("maxOffsetsPerTrigger", MAX_OFFSETS)
        .option("failOnDataLoss", "false")
        .load()
    )
    parsed = (
        raw.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("d"))
        .select("d.*")
        .withColumn("row_hash", F.xxhash64(*COLUMNS))
    )
    # Exact duplicates sit up to ~100k rows apart, so no watermark can bound them.
    # State is one 8-byte hash per row (~100k rows): small enough to keep forever.
    return clean(parsed.dropDuplicates(["row_hash"]))


MAX_PAYLOAD_BYTES = 14 * 1024  # keep below Power BI streaming model request limit


def chunk_rows(rows, max_bytes=MAX_PAYLOAD_BYTES):
    """Split rows into JSON arrays no larger than max_bytes each."""
    chunks, current = [], []
    for row in rows:
        candidate = current + [row]
        if current and len(json.dumps(candidate).encode("utf-8")) > max_bytes:
            chunks.append(current)
            current = [row]
        else:
            current = candidate
    if current:
        chunks.append(current)
    return chunks


def push_to_powerbi(rows, batch_id):
    """Send to the optional Power BI streaming API; Desktop reads the SQL warehouse."""
    enabled = os.environ.get("POWERBI_PUSH_ENABLED", "false").strip().lower()
    if enabled not in {"1", "true", "yes"}:
        return
    url = (os.environ.get("POWERBI_PUSH_URL") or os.environ.get("PBI_AGG_URL") or "").strip()
    mode = os.environ.get("POWERBI_PAYLOAD_MODE", "streaming").strip().lower()

    if not url or "PASTE_YOUR" in url or not rows:
        return
    if mode != "streaming":
        print("[powerbi] live streaming output requires POWERBI_PAYLOAD_MODE=streaming")
        return

    for chunk_number, chunk in enumerate(chunk_rows(rows), start=1):
        body = json.dumps(chunk).encode("utf-8")
        req = urllib.request.Request(
            url, data=body, headers={"Content-Type": "application/json"}, method="POST"
        )
        sent = False

        for attempt in range(4):
            try:
                with urllib.request.urlopen(req, timeout=30) as response:
                    print(
                        f"[powerbi] batch {batch_id}, chunk {chunk_number}: "
                        f"HTTP {response.status}; sent {len(chunk)} events"
                    )
                sent = True
                break
            except urllib.error.HTTPError as error:
                # Never print the URL because it contains the row key.
                detail = error.read().decode("utf-8", "replace")[:200]
                print(f"[powerbi] HTTP {error.code}: {detail}")
                if error.code not in (408, 429, 500, 502, 503, 504):
                    return
            except Exception as error:
                print(f"[powerbi] push error: {type(error).__name__}")

            if attempt < 3:
                time.sleep(2 ** attempt)

        if not sent:
            print(f"[powerbi] batch {batch_id}, chunk {chunk_number}: retries exhausted")
            return

        # The streaming model accepts up to five requests per second.
        time.sleep(0.25)


def handle_live_event_batch(batch_df, batch_id):
    """Push valid, newly arriving cleaned events to Power BI."""
    iso = "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"

    valid_events = batch_df.filter(
        F.col("event_time").isNotNull()
        & F.col("machine_id").isNotNull()
        & F.col("temperature").isNotNull()
        & F.col("pressure").isNotNull()
        & F.col("vibration").isNotNull()
        & F.col("machine_status").isin(0, 1, 2)
    )

    # timestamp is the Spark send time for the dashboard's live time window.
    # Original event_time remains available in the Parquet events output.
    payload = valid_events.select(
        F.date_format(F.current_timestamp(), iso).alias("timestamp"),
        "machine_id",
        "temperature",
        "vibration",
        "humidity",
        "pressure",
        "energy_consumption",
        "machine_status",
        "anomaly_flag",
        "predicted_remaining_life",
        "failure_type",
        "downtime_risk",
        "maintenance_required",
        "is_anomaly",
    )
    rows = [row.asDict(recursive=True) for row in payload.collect()]
    print(f"[powerbi] batch {batch_id}: {len(rows)} valid cleaned events ready")
    push_to_powerbi(rows, batch_id)

def write_sql_batch(batch_df, batch_id):
    """Stage one Spark micro-batch, then atomically upsert it into local SQL Server."""
    url = os.environ.get("SQLSERVER_JDBC_URL", "").strip()
    user = os.environ.get("SQLSERVER_USER", "")
    password = os.environ.get("SQLSERVER_PASSWORD", "")
    if not url or not user or not password:
        raise RuntimeError("Set SQLSERVER_JDBC_URL, SQLSERVER_USER, and SQLSERVER_PASSWORD in Docker/.env.")

    valid = batch_df.filter(
        F.col("event_id").isNotNull()
        & F.col("event_time").isNotNull()
        & F.col("machine_id").isNotNull()
        & F.col("temperature").isNotNull()
        & F.col("pressure").isNotNull()
        & F.col("vibration").isNotNull()
        & F.col("machine_status").isin(0, 1, 2)
    )
    if valid.isEmpty():
        print(f"[sql] batch {batch_id}: no valid rows")
        return

    # Match the warehouse DECIMAL columns and turn NaN/Infinity/overflow into NULL.
    typed = valid
    for name in ["temperature", "pressure", "vibration", "humidity", "energy_consumption", "predicted_remaining_life"]:
        typed = typed.withColumn(name, F.expr(f"try_cast({name} AS DECIMAL(12,4))"))
    typed = typed.withColumn("downtime_risk", F.expr("try_cast(downtime_risk AS DECIMAL(8,6))"))
    stage = typed.withColumn("batch_id", F.lit(int(batch_id)).cast("long")).select(
        "batch_id", "event_id", *EVENT_COLS
    )
    (stage.write.format("jdbc")
        .option("url", url)
        .option("dbtable", "streaming.SensorReadingStage")
        .option("user", user)
        .option("password", password)
        .option("driver", "com.microsoft.sqlserver.jdbc.SQLServerDriver")
        .option("batchsize", "500")
        .option("queryTimeout", "60")
        .mode("append")
        .save())

    # If Spark retries after this procedure commits, event_id prevents duplicates.
    connection = spark_connection = None
    statement = None
    try:
        spark_connection = batch_df.sparkSession._jvm.java.sql.DriverManager.getConnection(url, user, password)
        statement = spark_connection.prepareCall("{call streaming.ApplySensorReadingBatch(?)}")
        statement.setLong(1, int(batch_id))
        statement.execute()
        print(f"[sql] batch {batch_id}: staged and committed")
    finally:
        if statement is not None:
            statement.close()
        if spark_connection is not None:
            spark_connection.close()


def handle_aggregate_batch(batch_df, batch_id):
    """Write completed per-machine windows to Parquet for historical analysis."""
    if batch_df.rdd.isEmpty():
        return
    batch_df.write.mode("append").parquet(f"{PARQUET_ROOT}/aggregates")
    print(f"[aggregates] batch {batch_id}: completed windows saved to Parquet")

def main():
    spark = (
        SparkSession.builder.appName("iot-pipeline")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # Query 1: clean readings -> Parquet
    (
        read_clean_stream(spark)
        .writeStream.format("parquet")
        .outputMode("append")
        .option("path", f"{PARQUET_ROOT}/events")
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/events")
        .trigger(processingTime=TRIGGER)
        .start()
    )

    # Query 2: persist valid cleaned events in the local star warehouse.
    (
        read_clean_stream(spark)
        .writeStream.queryName("sql_server_sink")
        .outputMode("append")
        .foreachBatch(write_sql_batch)
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/sql_server")
        .trigger(processingTime=TRIGGER)
        .start()
    )

    # Query 3: completed event-time windows -> Parquet for historical analysis.
    (
        aggregate(read_clean_stream(spark).withWatermark("event_time", WATERMARK))
        .writeStream.outputMode("append")
        .foreachBatch(handle_aggregate_batch)
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/aggregates")
        .trigger(processingTime=TRIGGER)
        .start()
    )
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()



