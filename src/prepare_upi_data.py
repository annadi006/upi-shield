
import csv
from pathlib import Path

# Find the project and input/output files.
PROJECT_DIR = Path(__file__).resolve().parent.parent
INPUT_FILE = PROJECT_DIR / "data" / "raw" / "indian_banking_transactions.csv"
OUTPUT_FILE = PROJECT_DIR / "data" / "processed" / "upi_transactions.csv"

# Ensure the output directory exists.
OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)

total_rows = 0
upi_rows = 0

# Read the original dataset and write only UPI records.
with INPUT_FILE.open("r", encoding="utf-8-sig", newline="") as source:
    reader = csv.DictReader(source)

    # Preserve the original column names.
    with OUTPUT_FILE.open("w", encoding="utf-8", newline="") as target:
        writer = csv.DictWriter(target, fieldnames=reader.fieldnames)
        writer.writeheader()

        for row in reader:
            total_rows += 1

            if row["transaction_type"].strip() == "UPI":
                writer.writerow(row)
                upi_rows += 1

print("===== UPI DATA PREPARATION COMPLETE =====")
print(f"Source records scanned: {total_rows:,}")
print(f"UPI records written: {upi_rows:,}")
print(f"Output file: {OUTPUT_FILE}")
