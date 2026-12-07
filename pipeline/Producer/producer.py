"""Reliable CSV -> Kafka producer.

Run from the project root:
    py -m pip install kafka-python
    py Producer/producer.py
"""
import csv
import json
import os
import sys
import time
from pathlib import Path

from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "machine_readings")
CSV_FILE = Path(__file__).resolve().parents[1] / "Data" / "smart_manufacturing_data_dirty.csv"
DELAY_SECONDS = float(os.getenv("PRODUCER_DELAY_SECONDS", "10"))
BATCH_SIZE = 5


def ensure_topic():
    """Create the topic before producing; harmless if it already exists."""
    admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP_SERVERS, client_id="csv-topic-setup")
    try:
        try:
            admin.create_topics([NewTopic(name=TOPIC, num_partitions=3, replication_factor=1)], timeout_ms=30000)
            print(f"Created Kafka topic: {TOPIC}")
        except TopicAlreadyExistsError:
            print(f"Kafka topic already exists: {TOPIC}")
    finally:
        admin.close()


def main():
    if not CSV_FILE.is_file():
        raise FileNotFoundError(f"CSV file not found: {CSV_FILE}")

    print(f"Connecting to Kafka at {BOOTSTRAP_SERVERS} ...")
    ensure_topic()

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8"),
        acks="all",
        retries=10,
        max_in_flight_requests_per_connection=1,
        request_timeout_ms=30000,
    )

    sent = 0
    failed = 0
    try:
        with CSV_FILE.open("r", encoding="utf-8-sig", newline="") as file:
            reader = csv.DictReader(file)
            required = {"timestamp", "machine_id"}
            missing = required - set(reader.fieldnames or [])
            if missing:
                raise ValueError(f"CSV is missing required columns: {sorted(missing)}")

            print(f"Reading: {CSV_FILE}")
            print(f"Sending records to topic '{TOPIC}'. Ctrl+C to stop.")
            for row_number, row in enumerate(reader, start=1):
                try:
                    # Wait for broker acknowledgement: don't print a false success.
                    metadata = producer.send(TOPIC, value=row).get(timeout=30)
                    sent += 1
                    if sent <= 5 or sent % 100 == 0:
                        print(
                            f"ACK {sent}: topic={metadata.topic}, "
                            f"partition={metadata.partition}, offset={metadata.offset}"
                        )
                except Exception as exc:
                    failed += 1
                    print(f"ERROR sending CSV row {row_number}: {exc}", file=sys.stderr)
                    raise

                if DELAY_SECONDS > 0:
                    time.sleep(DELAY_SECONDS)

        producer.flush(timeout=30)
        print(f"Finished. Confirmed Kafka records: {sent}; failed: {failed}")
    finally:
        producer.close(timeout=30)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nProducer interrupted.")
    except Exception as exc:
        print(f"PRODUCER FAILED: {exc}", file=sys.stderr)
        raise
