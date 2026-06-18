"""
Netflix-style view event consumer (KRaft-mode Kafka cluster).

Demonstrates:
  - Consumer group processing on a KRaft cluster
  - Real-time analytics on streaming view events
"""

import json
from collections import defaultdict

import kafka_compat

kafka_compat.apply()

from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

from config import BOOTSTRAP_SERVERS, CONSUMER_GROUP, TOPIC_NAME


def create_consumer() -> KafkaConsumer:
    return KafkaConsumer(
        TOPIC_NAME,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=CONSUMER_GROUP,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        key_deserializer=lambda k: k.decode("utf-8") if k else None,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )


def main() -> None:
    print("=" * 60)
    print("Netflix View Event Consumer (KRaft Kafka)")
    print(f"Broker: {BOOTSTRAP_SERVERS}  |  Topic: {TOPIC_NAME}")
    print(f"Consumer Group: {CONSUMER_GROUP}")
    print("Press Ctrl+C to stop.")
    print("=" * 60)

    genre_counts: dict[str, int] = defaultdict(int)
    consumer = None

    try:
        consumer = create_consumer()
    except NoBrokersAvailable:
        print("\nError: Cannot connect to Kafka broker.")
        print("Start the cluster first:  docker compose up -d")
        return

    try:
        for message in consumer:
            event = message.value
            genre_counts[event["genre"]] += 1

            print(
                f"partition={message.partition} | offset={message.offset} | "
                f"key={message.key} | {event['event_type']:12s} | "
                f"{event['title']} ({event['genre']}) | "
                f"device={event['device']}"
            )
            print(f"  -> genre totals: {dict(genre_counts)}")
    except KeyboardInterrupt:
        print("\nStopped by user.")
    finally:
        if consumer is not None:
            consumer.close()
            print("Consumer closed.")


if __name__ == "__main__":
    main()
