import csv
import json
import os
import time
import glob
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "pet-sales")
DATA_DIR = os.getenv("DATA_DIR", "./data")
DELAY_MS = float(os.getenv("DELAY_MS", "10"))

def wait_for_kafka():
    time.sleep(15)  # ждём пока Kafka полностью поднимется
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode("utf-8")
            )
            print("Connected to Kafka")
            return producer
        except NoBrokersAvailable:
            print("Waiting for Kafka...")
            time.sleep(5)

def main():
    producer = wait_for_kafka()
    csv_files = sorted(glob.glob(os.path.join(DATA_DIR, "*.csv")))
    print(f"Found {len(csv_files)} CSV files")

    total = 0
    for filepath in csv_files:
        print(f"Processing {filepath}")
        with open(filepath, encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                producer.send(TOPIC, value=dict(row))
                total += 1
                if total % 100 == 0:
                    print(f"Sent {total} messages")
                time.sleep(DELAY_MS / 1000)

    producer.flush()
    print(f"Done. Total messages sent: {total}")

if __name__ == "__main__":
    main()
