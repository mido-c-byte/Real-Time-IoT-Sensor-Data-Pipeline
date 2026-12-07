import json
from kafka import KafkaConsumer

consumer = KafkaConsumer(
    "machine_readings",
    bootstrap_servers="127.0.0.1:9092",
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    group_id="machine-consumer-group",
    value_deserializer=lambda value: json.loads(value.decode("utf-8")),
)
print("Consumer is listening to machine_readings...")
try:
    for message in consumer:
        print("Topic:", message.topic, "Partition:", message.partition,
              "Offset:", message.offset, "Data:", message.value)
except KeyboardInterrupt:
    print("Consumer stopped.")
finally:
    consumer.close()
