"""
Uber-style ride event consumer (Zookeeper-coordinated Kafka cluster).

Demonstrates:
  - Consumer subscribing to a topic
  - Consumer group for load-balanced processing
  - Reading from all partitions
"""

import json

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
    print("Uber Ride Event Consumer (Zookeeper + Kafka)")
    print(f"Broker: {BOOTSTRAP_SERVERS}  |  Topic: {TOPIC_NAME}")
    print(f"Consumer Group: {CONSUMER_GROUP}")
    print("Press Ctrl+C to stop.")
    print("=" * 60)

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
            print(
                f"partition={message.partition} | offset={message.offset} | "
                f"key={message.key} | {event['event_type']:18s} | "
                f"city={event['city']} | fare=${event['fare_usd']}"
            )
    except KeyboardInterrupt:
        print("\nStopped by user.")
    finally:
        if consumer is not None:
            consumer.close()
            print("Consumer closed.")


if __name__ == "__main__":
    main()
