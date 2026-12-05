# UPI Shield — Project Highlights

## Project Overview
UPI Shield is a real-time fraud detection and data reliability platform designed to process UPI transactions, identify suspicious activity, and monitor pipeline health.

## Key Engineering Features
- Real-time transaction ingestion using Apache Kafka.
- Stream processing and fraud detection using PySpark Structured Streaming.
- PostgreSQL storage for transactions and fraud alerts.
- Dead Letter Queue (DLQ) for invalid transactions.
- Retry handling for failed notification delivery.
- Apache Airflow DAGs for automated monitoring.
- Power BI dashboard for fraud and notification monitoring.

## Project Metrics
- 153,986 UPI transactions processed.
- 1,211 fraud-labelled transactions.
- 0.79% fraud rate in the prepared dataset.
- 15 fraud alerts recorded.
- 93.33% notification delivery success rate in the recorded test results.

## Technologies
Python | Apache Kafka | PySpark | PostgreSQL | Apache Airflow | Docker | Power BI

## What I Learned
- Building data pipelines with streaming architecture.
- Handling invalid records and failed processing.
- Implementing retries and monitoring.
- Integrating multiple data engineering technologies.
- Creating operational dashboards.

## Author
Aditya Prakash
