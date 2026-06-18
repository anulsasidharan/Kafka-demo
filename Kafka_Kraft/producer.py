"""
Netflix-style view event producer (KRaft-mode Kafka cluster).

Demonstrates:
  - Producer on a KRaft cluster (no Zookeeper)
  - Partitioning by user_id for per-user event ordering
  - Streaming analytics use case
"""

import json
import random
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

from config import BOOTSTRAP_SERVERS, TOPIC_NAME

EVENT_TYPES = ["play", "pause", "resume", "complete", "add_to_list"]

TITLES = [
    ("Stranger Things", "TV-14", "Sci-Fi"),
    ("The Crown", "TV-MA", "Drama"),
    ("Squid Game", "TV-MA", "Thriller"),
    ("Wednesday", "TV-14", "Comedy"),
    ("Ozark", "TV-MA", "Crime"),
    ("Bridgerton", "TV-MA", "Romance"),
]


def create_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
        retries=3,
    )


def generate_view_event() -> tuple[str, dict]:
    title, rating, genre = random.choice(TITLES)
    user_id = f"user-{random.randint(10000, 99999)}"
    event_type = random.choice(EVENT_TYPES)

    event = {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "user_id": user_id,
        "title": title,
        "genre": genre,
        "content_rating": rating,
        "watch_duration_sec": random.randint(30, 3600),
        "device": random.choice(["tv", "mobile", "tablet", "web"]),
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    return user_id, event


def main() -> None:
    print("=" * 60)
    print("Netflix View Event Producer (KRaft Kafka)")
    print(f"Broker: {BOOTSTRAP_SERVERS}  |  Topic: {TOPIC_NAME}")
    print("=" * 60)

    try:
        producer = create_producer()
    except NoBrokersAvailable:
        print("\nError: Cannot connect to Kafka broker.")
        print("Start the cluster first:  docker compose up -d")
        return

    try:
        for i in range(1, 21):
            user_id, event = generate_view_event()
            future = producer.send(TOPIC_NAME, key=user_id, value=event)
            record = future.get(timeout=10)

            print(
                f"[{i:02d}] {event['event_type']:12s} | "
                f"user={user_id} | partition={record.partition} | "
                f"offset={record.offset} | {event['title']}"
            )
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nStopped by user.")
    finally:
        producer.flush()
        producer.close()
        print("\nProducer closed.")


if __name__ == "__main__":
    main()
