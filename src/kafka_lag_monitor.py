import os
from kafka import KafkaConsumer, TopicPartition

BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "localhost:9092"
)

TOPIC = "upi-transactions"
GROUP_ID = "upi-fraud-detector-v2"

consumer = KafkaConsumer(
    bootstrap_servers=[BOOTSTRAP_SERVERS],
    enable_auto_commit=False,
    group_id=GROUP_ID,
)

try:
    partitions = consumer.partitions_for_topic(TOPIC)

    if not partitions:
        raise RuntimeError("Kafka topic not found")

    topic_partitions = [
        TopicPartition(TOPIC, partition)
        for partition in sorted(partitions)
    ]

    end_offsets = consumer.end_offsets(topic_partitions)

    total_lag = 0

    print("\nUPI SHIELD - KAFKA CONSUMER MONITOR")
    print("-" * 55)

    for tp in topic_partitions:
        committed = consumer.committed(tp)
        latest = end_offsets[tp]

        if committed is None:
            print(
                f"Partition {tp.partition}: "
                "No committed offset yet"
            )
            continue

        lag = max(0, latest - committed)
        total_lag += lag

        print(
            f"Partition {tp.partition} | "
            f"Committed: {committed} | "
            f"Latest: {latest} | "
            f"Lag: {lag}"
        )

    print("-" * 55)
    print(f"TOTAL CONSUMER LAG: {total_lag}")

    if total_lag > 100:
       print(
        f"CRITICAL: Kafka consumer lag is {total_lag}. "
        "Threshold exceeded!",
        flush=True
       )
       raise RuntimeError(
           f"Kafka consumer lag exceeded threshold: {total_lag} > 100"
       )
    else:
       print(
        "Kafka consumer lag is within threshold.",
        flush=True
       )
finally:
    consumer.close()