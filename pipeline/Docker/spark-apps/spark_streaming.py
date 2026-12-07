"""Kafka -> Spark Structured Streaming cleaning -> Power BI Push API.

Expected Power BI table columns (create the API semantic model with these exact
names and compatible types): timestamp, machine_id, temperature, vibration,
humidity, pressure, energy_consumption, machine_status, anomaly_flag,
predicted_remaining_life, failure_type, downtime_risk, maintenance_required,
is_anomaly.
"""
import json
import os
import sys
import time
import urllib.error
import urllib.request

from pyspark.sql import SparkSession, functions as F, types as T

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "machine_readings")
POWERBI_PUSH_URL = os.getenv("POWERBI_PUSH_URL", "").strip()

POWERBI_PAYLOAD_MODE = os.getenv("POWERBI_PAYLOAD_MODE", "streaming").strip().lower()
# "streaming": Power BI Service streaming-model URL; body is a JSON array.
# "push": REST API .../tables/<table>/rows; body is {"rows": [...]}.
if POWERBI_PAYLOAD_MODE not in ("streaming", "push"):
    raise RuntimeError("POWERBI_PAYLOAD_MODE must be 'streaming' or 'push'.")
POWERBI_ENABLED = bool(POWERBI_PUSH_URL) and "PASTE_YOUR" not in POWERBI_PUSH_URL
if POWERBI_ENABLED:
    print(f"Power BI output enabled (payload mode: {POWERBI_PAYLOAD_MODE}).")
else:
    print("WARNING: POWERBI_PUSH_URL is empty. Spark will still consume and clean Kafka data; Power BI output is disabled.")

schema = T.StructType([
    T.StructField("timestamp", T.StringType(), True),
    T.StructField("machine_id", T.StringType(), True),
    T.StructField("temperature", T.StringType(), True),
    T.StructField("vibration", T.StringType(), True),
    T.StructField("humidity", T.StringType(), True),
    T.StructField("pressure", T.StringType(), True),
    T.StructField("energy_consumption", T.StringType(), True),
    T.StructField("machine_status", T.StringType(), True),
    T.StructField("anomaly_flag", T.StringType(), True),
    T.StructField("predicted_remaining_life", T.StringType(), True),
    T.StructField("failure_type", T.StringType(), True),
    T.StructField("downtime_risk", T.StringType(), True),
    T.StructField("maintenance_required", T.StringType(), True),
])

numeric_types = {
    "machine_id": "double",
    "temperature": "double",
    "vibration": "double",
    "humidity": "double",
    "pressure": "double",
    "energy_consumption": "double",
    "machine_status": "int",
    "anomaly_flag": "int",
    "predicted_remaining_life": "int",
    "downtime_risk": "double",
    "maintenance_required": "int",
}


def post_rows(rows):
    """Send a list of row dictionaries to the Power BI API with retries."""
    payload = rows if POWERBI_PAYLOAD_MODE == "streaming" else {"rows": rows}
    body = json.dumps(payload, allow_nan=False).encode("utf-8")
    request = urllib.request.Request(
        POWERBI_PUSH_URL,
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    for attempt in range(5):
        try:
            with urllib.request.urlopen(request, timeout=30) as response:
                if response.status not in (200, 201, 202, 204):
                    raise RuntimeError(f"Power BI returned HTTP {response.status}")
            return
        except urllib.error.HTTPError as exc:
            # Do not print the URL because it contains the secret row key.
            error_body = exc.read().decode("utf-8", errors="replace")[:500]
            if exc.code not in (408, 429, 500, 502, 503, 504):
                raise RuntimeError(
                    f"Power BI rejected the request (HTTP {exc.code}): {error_body}"
                ) from exc
            if attempt == 4:
                raise
        except (urllib.error.URLError, TimeoutError):
            if attempt == 4:
                raise
        time.sleep(2 ** attempt)


def send_batch(batch_df, batch_id):
    cleaned_count = batch_df.count()
    if cleaned_count == 0:
        print(f"Micro-batch {batch_id}: 0 cleaned rows (nothing to forward)")
        return

    print(f"Micro-batch {batch_id}: {cleaned_count} cleaned rows ready")
    if not POWERBI_ENABLED:
        print(f"Micro-batch {batch_id}: Kafka -> Spark cleaning works; Power BI is not configured yet")
        return

    records = [json.loads(line) for line in batch_df.toJSON().collect()]
    # Keep each request safely below the streaming endpoint's small payload limit.
    max_payload_bytes = 10 * 1024
    chunk = []
    sent = 0
    for record in records:
        candidate = chunk + [record]
        wrapper = candidate if POWERBI_PAYLOAD_MODE == "streaming" else {"rows": candidate}
        candidate_bytes = len(json.dumps(wrapper, allow_nan=False).encode("utf-8"))
        if chunk and candidate_bytes > max_payload_bytes:
            post_rows(chunk)
            sent += len(chunk)
            chunk = [record]
        else:
            chunk = candidate

    if chunk:
        post_rows(chunk)
        sent += len(chunk)
    print(f"Micro-batch {batch_id}: successfully sent {sent} cleaned rows to Power BI")


spark = (
    SparkSession.builder
    .appName("SmartManufacturing-Kafka-to-PowerBI")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "latest")
    .option("failOnDataLoss", "false")
    .option("maxOffsetsPerTrigger", 500)
    .load()
)

parsed = raw.select(F.from_json(F.col("value").cast("string"), schema).alias("r")).select("r.*")

# Normalize common missing-value markers before parsing or casting.
# The source CSV contains blanks, N/A, NaN, and literal null strings.
missing_tokens = ("", "null", "none", "n/a", "na", "nan")
for field in parsed.columns:
    normalized = F.lower(F.trim(F.col(field)))
    parsed = parsed.withColumn(
        field,
        F.when(
            F.col(field).isNull() | normalized.isin(*missing_tokens),
            F.lit(None).cast("string"),
        ).otherwise(F.trim(F.col(field)))
    )

# The source contains more than one timestamp format.
clean = parsed.withColumn(
    "timestamp",
    F.coalesce(
        F.try_to_timestamp(F.col("timestamp"), F.lit("yyyy-MM-dd HH:mm:ss")),
        F.try_to_timestamp(F.col("timestamp"), F.lit("MM-dd-yyyy hh:mm a")),
        F.try_to_timestamp(F.col("timestamp"), F.lit("dd-MM-yyyy hh:mm a")),
        F.try_to_timestamp(F.col("timestamp")),
    ),
)
for name, dtype in numeric_types.items():
    source_value = F.lower(F.trim(F.col(name)))

    if dtype == "int":
        # Some boolean-like source values (especially maintenance_required)
        # are written as True/False or yes/no instead of 1/0.
        normalized_boolean = (
            F.when(source_value.isin("true", "yes", "y"), F.lit(1))
             .when(source_value.isin("false", "no", "n"), F.lit(0))
             .otherwise(F.expr(f"try_cast(`{name}` AS INT)"))
        )
        clean = clean.withColumn(name, normalized_boolean.cast("int"))
    else:
        # try_cast converts malformed values such as N/A into NULL instead of
        # failing the entire streaming micro-batch.
        clean = clean.withColumn(name, F.expr(f"try_cast(`{name}` AS DOUBLE)"))
        # Convert IEEE NaN values into SQL NULLs; JSON serializers/Power BI cannot use NaN.
        clean = clean.withColumn(
            name,
            F.when(F.isnan(F.col(name)), F.lit(None).cast("double")).otherwise(F.col(name))
        )
# The source CSV contains machine IDs such as "43.0"; normalize them to whole numbers.
clean = clean.withColumn("machine_id", F.col("machine_id").cast("int"))
clean = clean.withColumn("failure_type", F.col("failure_type").cast("string"))

# Drop records that cannot identify a machine or have an invalid event timestamp.
clean = clean.filter(F.col("timestamp").isNotNull() & F.col("machine_id").isNotNull())
clean = clean.withColumn("is_anomaly", F.coalesce(F.col("anomaly_flag") == 1, F.lit(False)))
clean = clean.select(
    "timestamp", "machine_id", "temperature", "vibration", "humidity",
    "pressure", "energy_consumption", "machine_status", "anomaly_flag",
    "predicted_remaining_life", "failure_type", "downtime_risk",
    "maintenance_required", "is_anomaly",
)

query = (
    clean.writeStream
    .outputMode("append")
    .foreachBatch(send_batch)
    .option("checkpointLocation", "/opt/spark-checkpoints/powerbi-cleaned-live")
    .trigger(processingTime="10 seconds")
    .start()
)
query.awaitTermination()
