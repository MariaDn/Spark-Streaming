import requests
import json
import os
from kafka import KafkaProducer

KAFKA_BROKER = os.environ.get("KAFKA_BROKER", "kafka:9092")
KAFKA_INPUT_TOPIC = os.environ.get("KAFKA_INPUT_TOPIC", "input")

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

url = "https://stream.wikimedia.org/v2/stream/page-create"
print(f"Streaming from {url} to Kafka topic {KAFKA_INPUT_TOPIC}...")

with requests.get(url, stream=True) as r:
    for raw_line in r.iter_lines():
        if not raw_line:
            continue  # skip empty lines

        line = raw_line.decode("utf-8")

        # Only process actual data lines
        if line.startswith("data: "):
            try:
                data = json.loads(line[6:])  # remove 'data: ' prefix
                producer.send(KAFKA_INPUT_TOPIC, data)
            except json.JSONDecodeError:
                continue  # skip invalid JSON