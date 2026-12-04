
import csv
from collections import Counter
from pathlib import Path

# Locate the CSV relative to this Python file.
PROJECT_DIR = Path(__file__).resolve().parent.parent
CSV_FILE = PROJECT_DIR / "data" / "raw" / "indian_banking_transactions.csv"

# Count transaction types, fraud labels, and missing values.
transaction_types = Counter()
fraud_labels = Counter()
missing_values = Counter()
total_rows = 0

print("Reading dataset... Please wait.")

# Read one row at a time to avoid loading the entire CSV into memory.
with CSV_FILE.open("r", encoding="utf-8-sig", newline="") as file:
    reader = csv.DictReader(file)

    for row in reader:
        total_rows += 1

        # Count payment types, such as UPI and POS.
        transaction_types[row["transaction_type"].strip()] += 1

        # Count fraud labels, such as 0 and 1.
        fraud_labels[row["is_fraud"].strip()] += 1

        # Count missing or blank values in each column.
        for column, value in row.items():
            if value is None or not value.strip():
                missing_values[column] += 1

print("\n===== DATASET SUMMARY =====")
print(f"Total transactions: {total_rows:,}")

print("\n===== TRANSACTION TYPES =====")
for name, count in transaction_types.most_common():
    print(f"{name}: {count:,}")

print("\n===== FRAUD LABELS =====")
for label, count in sorted(fraud_labels.items()):
    print(f"Label {label}: {count:,}")

print("\n===== MISSING VALUES =====")
if missing_values:
    for column, count in missing_values.most_common():
        print(f"{column}: {count:,}")
else:
    print("No blank values found.")


# Count UPI transactions and their fraud labels separately.
upi_total = 0
upi_fraud = 0

with CSV_FILE.open("r", encoding="utf-8-sig", newline="") as file:
    reader = csv.DictReader(file)

    for row in reader:
        # Keep only UPI transactions.
        if row["transaction_type"].strip() == "UPI":
            upi_total += 1

            # Label 1 means fraud according to this dataset.
            if row["is_fraud"].strip() == "1":
                upi_fraud += 1

print("\n===== UPI FRAUD SUMMARY =====")
print(f"Total UPI transactions: {upi_total:,}")
print(f"UPI fraud-labelled transactions: {upi_fraud:,}")

if upi_total > 0:
    fraud_rate = (upi_fraud / upi_total) * 100
    print(f"UPI fraud-label rate: {fraud_rate:.2f}%")
