
import csv
import json
import time
import uuid
from pathlib import Path
from datetime import datetime, timezone

# Find the project directory based on this script's location.
PROJECT_DIR = Path(__file__).resolve().parent.parent

# Read the prepared UPI transactions.
INPUT_FILE = PROJECT_DIR / "data" / "processed" / "upi_transactions.csv"

# Write simulated transaction events here.
OUTPUT_DIR = PROJECT_DIR / "data" / "events"
OUTPUT_FILE = OUTPUT_DIR / "upi_events.jsonl"

# Simulate one transaction arriving every second.
EVENT_INTERVAL_SECONDS = 1


def generate_events():
    # Create the output folder if it does not exist.
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    # Read the prepared CSV and write one JSON event per line.
    with INPUT_FILE.open("r", newline="", encoding="utf-8") as csv_file:
        reader = csv.DictReader(csv_file)

        with OUTPUT_FILE.open("w", encoding="utf-8") as output_file:
            for index, row in enumerate(reader):
                if index >= 10:
                    break
                # Add an event ID and the time the event was generated.
                event = {
                    "event_id": str(uuid.uuid4()),
                    "event_timestamp": datetime.now(timezone.utc).isoformat(),
                    "transaction_id": row["transaction_id"],
                    "customer_id": row["customer_id"],
                    "transaction_date": row["transaction_date"],
                    "transaction_time": row["transaction_time"],
                    "transaction_amount": float(row["transaction_amount"]),
                    "transaction_direction": row["transaction_direction"],
                    "merchant_category": row["merchant_category"],
                    "transaction_status": row["transaction_status"],
                    "channel": row["channel"],
                    "is_fraud": int(row["is_fraud"]),
                }

                # Convert the event into JSON and save it as one line.
                output_file.write(json.dumps(event) + "\n")
                output_file.flush()

                print(
                    f"Generated event: {event['transaction_id']} | "
                    f"Amount: {event['transaction_amount']}"
                )

                # Pause to simulate real-time arrivals.
                time.sleep(EVENT_INTERVAL_SECONDS)

    print(f"\nEvent generation complete. Output: {OUTPUT_FILE}")


if __name__ == "__main__":
    generate_events()
