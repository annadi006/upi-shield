
import json
import time
from pathlib import Path
from kafka import KafkaProducer

# Locate the existing UPI transaction events file
PROJECT_DIR = Path(__file__).resolve().parents[1]
EVENTS_FILE = PROJECT_DIR / "data" / "events" / "upi_events.jsonl"

# Connect to Kafka running in Docker on your Windows machine
producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
)

def stream_transactions():
    # Read each JSON event and send it to Kafka
    with EVENTS_FILE.open("r", encoding="utf-8") as file:
        for line in file:
            if not line.strip():
                continue

            event = json.loads(line)

            # Publish the transaction event
            future = producer.send("upi-transactions", value=event)
            metadata = future.get(timeout=10)

            print(
                f"Sent transaction {event.get('transaction_id')} "
                f"to partition {metadata.partition}"
            )

            # Simulate a small delay between incoming transactions
            time.sleep(1)

    producer.flush()
    print("Finished streaming transaction events.")

if __name__ == "__main__":
    try:
        stream_transactions()
    finally:
        producer.close()
