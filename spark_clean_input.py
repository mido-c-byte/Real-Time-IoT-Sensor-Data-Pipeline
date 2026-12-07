"""Clean the Kafka input topic with Spark 3.5. Run inside spark-master."""
import argparse
from functools import partial
from pathlib import Path
from uuid import uuid4

from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.types import StringType, StructField, StructType

MEASUREMENTS = (
    "temperature", "pressure", "vibration", "humidity", "energy_consumption",
    "predicted_remaining_life", "downtime_risk",
)
FIELDS = ("timestamp", "machine_id", *MEASUREMENTS, "machine_status",
          "anomaly_flag", "failure_type", "maintenance_required")
REQUIRED = ("timestamp", "machine_id", "temperature", "pressure", "vibration", "machine_status")


def parse_events(messages):
    schema = StructType([StructField(name, StringType()) for name in (*FIELDS, "_corrupt_record")])
    events = messages.select("topic", "partition", "offset", F.col("value").cast("string").alias("raw_record"))
    events = events.withColumn("parsed", F.from_json("raw_record", schema))
    # Hash original field values before normalization, independent of JSON key order.
    events = events.withColumn("row_hash", F.sha2(F.to_json(F.struct(
        *[F.col(f"parsed.{name}").alias(name) for name in FIELDS]
    )), 256))
    malformed = F.col("parsed").isNull() | F.col("parsed._corrupt_record").isNotNull()
    events = events.withColumn("malformed", malformed)
    for name in FIELDS:
        value = F.regexp_replace(F.col(f"parsed.{name}"), r"^\s+|\s+$", "")
        events = events.withColumn(name, F.when(~F.lower(value).isin("", "nan", "n/a", "null"), value))
    events = events.drop("parsed").withColumn("timestamp", F.try_to_timestamp(
        "timestamp", F.lit("yyyy-MM-dd HH:mm:ss")
    ))
    for name in (*MEASUREMENTS, "machine_status", "anomaly_flag"):
        number = F.expr(f"try_cast({name} as double)")
        events = events.withColumn(name, F.when(F.abs(number) < float("inf"), number))
    for name, codes in (("machine_status", (0, 1, 2)), ("anomaly_flag", (0, 1))):
        value = F.col(name)
        events = events.withColumn(name, F.when(value.isin(*codes), value.cast("int")))
    flag = F.lower(F.col("maintenance_required"))
    label = F.initcap(F.lower(F.col("failure_type")))
    return (events.withColumn("maintenance_required", F.when(flag.isin("yes", "true", "1"), 1)
                             .when(flag.isin("no", "false", "0"), 0))
            .withColumn("failure_type", F.when(label == "Vibration Isue", "Vibration Issue")
                        .when(label == "Overheatng", "Overheating").otherwise(label)))


def write_batch(events, batch_id, root):
    # One writer per output/checkpoint pair. Directory rename publishes a whole
    # batch on the shared local filesystem. A retried committed batch is skipped.
    final = root / f"batch-{batch_id:020d}"
    if final.exists() or events.isEmpty():
        return
    previous = list(root.glob("batch-*"))
    if previous:
        seen = (events.sparkSession.read.parquet(*map(str, previous))
                .filter(~F.col("malformed")).select("row_hash").distinct()
                .withColumn("seen_before", F.lit(True)))
        events = events.join(seen, "row_hash", "left")
    else:
        events = events.withColumn("seen_before", F.lit(False))

    order = Window.partitionBy("row_hash", "malformed").orderBy("partition", "offset")
    events = events.withColumn("position", F.row_number().over(order))
    duplicate = ~F.col("malformed") & (F.coalesce("seen_before", F.lit(False)) | (F.col("position") > 1))
    reasons = [F.when(F.col("malformed"), "invalid JSON record")]
    reasons.extend(F.when(F.col(name).isNull(), f"missing or invalid {name}") for name in REQUIRED)
    reasons.append(F.when(duplicate, "exact duplicate"))
    result = (events.withColumn("reason", F.concat_ws("; ", *reasons))
              .withColumn("outcome", F.when(F.col("reason") == "", "accepted").otherwise("rejected"))
              .drop("position", "seen_before"))
    staging = root / f".pending-{batch_id}-{uuid4().hex}"
    result.write.partitionBy("outcome").parquet(str(staging))
    staging.rename(final)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--available-now", action="store_true", help="Drain the current backlog and exit")
    args = parser.parse_args()
    spark = (SparkSession.builder.appName("IoTSensorCleaning")
             .config("spark.sql.shuffle.partitions", "2")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.legacy.timeParserPolicy", "CORRECTED").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    root = Path("/opt/data/output/iot_sensor")
    checkpoint = Path("/opt/data/checkpoint/iot_sensor")
    root.mkdir(parents=True, exist_ok=True)
    if any(root.glob("batch-*")) and not (checkpoint / "metadata").exists():
        raise RuntimeError("Restore the matching checkpoint before resuming this output.")
    source = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", "kafka:9092")
              .option("subscribe", "input").option("startingOffsets", "earliest")
              .option("maxOffsetsPerTrigger", 10000).load())
    writer = (parse_events(source).writeStream.queryName("iot_sensor_cleaning")
              .option("checkpointLocation", str(checkpoint))
              .foreachBatch(partial(write_batch, root=root)))
    if args.available_now:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime="10 seconds")
    writer.start().awaitTermination()


if __name__ == "__main__":
    main()
