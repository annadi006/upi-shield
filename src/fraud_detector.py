import os
import json
import csv
from pathlib import Path

import psycopg
from kafka import KafkaConsumer, KafkaProducer
from kafka import TopicPartition
from kafka.structs import OffsetAndMetadata
# Project paths
PROJECT_DIR = Path(__file__).resolve().parents[1]
ALERTS_FILE = PROJECT_DIR / "data" / "events" / "fraud_alerts.csv"

# PostgreSQL connection
DB_CONFIG = {
    "host": os.getenv("POSTGRES_HOST", "localhost"),
    "port": 5432,
    "dbname": "upi_shield",
    "user": "airflow",
    "password": os.getenv("DB_PASSWORD"),
}

# Connect to Kafka and listen for new transactions
consumer = KafkaConsumer(
    
    "upi-transactions",
    bootstrap_servers=[
    os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
],
    auto_offset_reset="latest",
    enable_auto_commit=False,
    group_id="upi-fraud-detector-v2",
value_deserializer=lambda value: value.decode("utf-8-sig", errors="replace"),
)
# Dead Letter Queue configuration
DLQ_TOPIC = "upi-transactions-dlq"

dlq_producer = KafkaProducer(
    bootstrap_servers=[
        os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    ],
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
)
def send_to_dlq(transaction, error_reason):
    """Send an invalid transaction to Kafka's Dead Letter Queue."""

    dlq_message = {
        "transaction": transaction,
        "error_reason": str(error_reason),
        "source": "upi-fraud-detector",
    }

    future = dlq_producer.send(
        DLQ_TOPIC,
        value=dlq_message
    )

    metadata = future.get(timeout=10)

    print(
        f"DLQ SAVED: {metadata.topic} | "
        f"Partition: {metadata.partition} | "
        f"Offset: {metadata.offset}",
        flush=True
    )


def validate_transaction(transaction):
    """Check whether a UPI transaction contains valid data."""

    if not isinstance(transaction, dict):
        raise ValueError("Transaction must be a JSON object")

    required_fields = [
        "transaction_id",
        "customer_id",
        "transaction_amount",
        "transaction_time",
    ]

    for field in required_fields:
        if field not in transaction or transaction[field] is None:
            raise ValueError(f"Missing required field: {field}")

    if not str(transaction["transaction_id"]).strip():
        raise ValueError("Transaction ID cannot be empty")

    if not str(transaction["customer_id"]).strip():
        raise ValueError("Customer ID cannot be empty")

    try:
        amount = float(transaction["transaction_amount"])
    except (TypeError, ValueError):
        raise ValueError("Transaction amount must be numeric")

    import math

    if not math.isfinite(amount) or amount <= 0:
        raise ValueError("Transaction amount must be positive and finite")

    from datetime import time

    try:
        time.fromisoformat(str(transaction["transaction_time"]))
    except ValueError:
        raise ValueError("Invalid transaction time")

    return True
    dlq_message = {
        "transaction": transaction,
        "error_reason": str(error_reason),
        "source": "upi-fraud-detector",
    }

    # Wait for Kafka to confirm the message was stored
    future = dlq_producer.send(DLQ_TOPIC, value=dlq_message)
    metadata = future.get(timeout=10)

    print(
        f"DLQ SAVED: {metadata.topic} | "
        f"Partition: {metadata.partition} | "
        f"Offset: {metadata.offset}",
        flush=True,
    )
def detect_fraud(transaction):
    """Apply simple demonstration fraud rules."""
    reasons = []
    amount = float(transaction.get("transaction_amount", 0))

    if amount >= 10000:
        reasons.append("High transaction amount")

    transaction_time = transaction.get("transaction_time")

    if transaction_time:
        hour = int(transaction_time.split(":")[0])

        if 0 <= hour <= 4 and amount >= 5000:
            reasons.append("High-value transaction at unusual hours")

    return reasons



def save_alert(transaction, reasons):
    """Save a new alert to PostgreSQL and CSV, avoiding duplicates."""

    transaction_id = str(transaction.get("transaction_id", ""))
    customer_id = transaction.get("customer_id")
    amount = float(transaction.get("transaction_amount", 0))
    reason_text = "; ".join(reasons)

    # Insert the alert into PostgreSQL; ignore duplicate transaction IDs
    with psycopg.connect(**DB_CONFIG) as conn:
        cursor = conn.execute(
            """
            INSERT INTO fraud_alerts
                (transaction_id, customer_id, amount, reasons)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (transaction_id) DO NOTHING
            RETURNING alert_id
            """,
            (transaction_id, customer_id, amount, reason_text),
        )
        alert_inserted = cursor.fetchone() is not None

    # Only write to CSV if PostgreSQL inserted a new alert
    if alert_inserted:
        ALERTS_FILE.parent.mkdir(parents=True, exist_ok=True)

        file_exists = ALERTS_FILE.exists()

        with open(ALERTS_FILE, "a", newline="", encoding="utf-8") as file:
            writer = csv.writer(file)

            # Write the header only when creating the file
            if not file_exists:
                writer.writerow([
                    "transaction_id",
                    "customer_id",
                    "amount",
                    "reasons",
                ])

            writer.writerow([
                transaction_id,
                customer_id,
                amount,
                reason_text,
            ])

    # True means a new alert was inserted; False means it was a duplicate
    return alert_inserted
print("UPI Shield fraud detector is listening for new transactions...")

try:
    for message in consumer:
        raw_transaction = message.value
        transaction = raw_transaction

        try:
            # Convert Kafka message into JSON
            transaction = json.loads(raw_transaction)

            # Validate transaction fields
            validate_transaction(transaction)

        except (json.JSONDecodeError, ValueError) as error:
            print(
                f"INVALID TRANSACTION: {error}",
                flush=True
            )

            # Send invalid transaction to Dead Letter Queue
            send_to_dlq(transaction, error)

            # Commit only after DLQ delivery succeeds
            consumer.commit({
    TopicPartition(message.topic, message.partition):
        OffsetAndMetadata(message.offset + 1, "")
})

            print(
                "DLQ OFFSET COMMITTED",
                flush=True
            )

            continue

        # Valid transaction: apply fraud detection
        reasons = detect_fraud(transaction)

        if reasons:
            saved = save_alert(transaction, reasons)

            if saved:
                print(
                    f"ALERT SAVED: {transaction.get('transaction_id')} — "
                    f"{'; '.join(reasons)}",
                    flush=True
                )
            else:
                print(
                    f"DUPLICATE IGNORED: {transaction.get('transaction_id')}",
                    flush=True
                )

        else:
            print(
                f"OK: {transaction.get('transaction_id')} — "
                "no rule triggered",
                flush=True
            )

        # Commit after successful processing
        consumer.commit()

        print(
            f"OFFSET COMMITTED: {transaction.get('transaction_id')}",
            flush=True
        )

except KeyboardInterrupt:
    print("Stopping fraud detector...")

except Exception as error:
    print(
        f"FRAUD DETECTOR ERROR: {error}",
        flush=True
    )
    print(
        "Processing failed. Uncommitted Kafka messages "
        "can be replayed after restart.",
        flush=True
    )
    raise

finally:
    consumer.close()
    dlq_producer.close()