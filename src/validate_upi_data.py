
import csv
from pathlib import Path

# Locate the prepared UPI dataset.
PROJECT_DIR = Path(__file__).resolve().parent.parent
CSV_FILE = PROJECT_DIR / "data" / "processed" / "upi_transactions.csv"

total_rows = 0
non_upi_rows = 0
fraud_labels = {"0": 0, "1": 0}
transaction_ids = set()
duplicate_ids = 0

with CSV_FILE.open("r", encoding="utf-8-sig", newline="") as file:
    reader = csv.DictReader(file)

    for row in reader:
        total_rows += 1

        # Every row in this file should be a UPI transaction.
        if row["transaction_type"].strip() != "UPI":
            non_upi_rows += 1

        # Count fraud labels.
        label = row["is_fraud"].strip()
        if label in fraud_labels:
            fraud_labels[label] += 1

        # Check whether transaction IDs are unique.
        transaction_id = row["transaction_id"].strip()
        if transaction_id in transaction_ids:
            duplicate_ids += 1
        transaction_ids.add(transaction_id)

print("===== UPI DATA QUALITY REPORT =====")
print(f"Total rows: {total_rows:,}")
print(f"Non-UPI rows: {non_upi_rows:,}")
print(f"Label 0: {fraud_labels['0']:,}")
print(f"Label 1: {fraud_labels['1']:,}")
print(f"Duplicate transaction IDs: {duplicate_ids:,}")

if total_rows == 153986 and non_upi_rows == 0 and duplicate_ids == 0:
    print("RESULT: BASIC VALIDATION PASSED")
else:
    print("RESULT: CHECK THE DATA QUALITY ISSUES ABOVE")
