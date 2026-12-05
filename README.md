\# UPI Shield — Real-Time Fraud Detection \& Data Reliability Platform



\## Project Overview



UPI Shield is a Data Engineering portfolio project designed to process UPI transactions, detect potentially fraudulent activities, and monitor data pipeline reliability.



The platform uses event-driven data processing to identify suspicious transactions, generate fraud alerts, and monitor notification delivery failures.



\## Technology Stack



\- \*\*Python\*\* — Transaction generation and processing

\- \*\*Apache Kafka\*\* — Real-time event streaming

\- \*\*PySpark Structured Streaming\*\* — Stream processing

\- \*\*PostgreSQL\*\* — Transaction and fraud data storage

\- \*\*Apache Airflow\*\* — Workflow orchestration and monitoring

\- \*\*Docker\*\* — Containerization

\- \*\*Power BI\*\* — Fraud monitoring dashboard

\- \*\*dbt\*\* — Data transformation



\## Key Features



\- Real-time UPI transaction processing

\- Fraud detection and risk monitoring

\- Duplicate transaction detection and idempotency

\- Event-time processing and late-arriving event handling

\- Dead Letter Queue (DLQ) for invalid transactions

\- Failed notification retry mechanism

\- Fraud alert monitoring

\- Pipeline health monitoring

\- Interactive Power BI dashboard



\## Architecture


## Architecture

The UPI Shield platform follows an event-driven data engineering architecture.

```mermaid
flowchart TD
    A[UPI Transaction Generator] --> B[Apache Kafka]
    B --> C[PySpark Structured Streaming]
    C --> D[Fraud Detection Engine]
    D --> E[(PostgreSQL)]
    D --> F[Dead Letter Queue]
    E --> G[Apache Airflow]
    G --> H[Fraud and Notification Monitoring]
    E --> I[Power BI Dashboard]
    H --> I
```


Invalid transactions are routed to a Dead Letter Queue (DLQ) for investigation and replay.



\## Project Structure



```text

upi-shield/

│

├── src/

│   ├── fraud\_detector.py

│   ├── fraud\_notification\_processor.py

│   ├── kafka\_lag\_monitor.py

│   ├── kafka\_producer.py

│   ├── transaction\_generator.py

│   ├── prepare\_upi\_data.py

│   ├── validate\_upi\_data.py

│   └── inspect\_dataset.py

│

├── Dockerfile.fraud-detector

├── .gitignore

└── README.md

```



\## Monitoring



The platform tracks:



\- Total UPI transactions

\- Fraud transaction count and fraud rate

\- Fraud alerts

\- Notification success and failure rates

\- Retry attempts

\- Permanently failed notifications

\- Kafka consumer lag



\## Dashboard



The Power BI dashboard provides real-time visibility into fraud detection and notification monitoring.

![UPI Shield Power BI Dashboard](images/dashboard.png)


\## Project Status



The core fraud detection, streaming, notification monitoring, and Docker-based infrastructure components have been developed.



Further improvements and documentation are ongoing.



\## Author



Aditya Prakash



Data Engineering | Python | SQL | Kafka | PySpark | Airflow | PostgreSQL | Docker

