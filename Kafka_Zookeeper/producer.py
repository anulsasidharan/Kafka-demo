"""
Uber-style ride event producer (Zookeeper-coordinated Kafka cluster).

Demonstrates:
  - Producer sending JSON events to a topic
  - Message key (rider_id) for partition routing
  - Real-world ride-sharing event types
"""

import json
import random
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

from config import BOOTSTRAP_SERVERS, TOPIC_NAME

EVENT_TYPES = [
    "ride_requested",
    "driver_assigned",
    "ride_started",
    "ride_completed",
    "payment_processed",
]

CITIES = [
    ("San Francisco", 37.7749, -122.4194),
    ("New York", 40.7128, -74.0060),
    ("Chicago", 41.8781, -87.6298),
    ("Austin", 30.2672, -97.7431),
]


def create_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
        retries=3,
    )


def generate_ride_event() -> tuple[str, dict]:
    city, lat, lon = random.choice(CITIES)
    rider_id = f"rider-{random.randint(1000, 9999)}"
    event_type = random.choice(EVENT_TYPES)

    event = {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "rider_id": rider_id,
        "driver_id": f"driver-{random.randint(100, 999)}",
        "city": city,
        "location": {
            "lat": round(lat + random.uniform(-0.05, 0.05), 4),
            "lon": round(lon + random.uniform(-0.05, 0.05), 4),
        },
        "fare_usd": round(random.uniform(8.0, 45.0), 2),
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    return rider_id, event


def main() -> None:
    print("=" * 60)
    print("Uber Ride Event Producer (Zookeeper + Kafka)")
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
            rider_id, event = generate_ride_event()
            future = producer.send(TOPIC_NAME, key=rider_id, value=event)
            record = future.get(timeout=10)

            print(
                f"[{i:02d}] {event['event_type']:18s} | "
                f"rider={rider_id} | partition={record.partition} | "
                f"offset={record.offset} | fare=${event['fare_usd']}"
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
