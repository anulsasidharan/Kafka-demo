"""Create the demo topic with multiple partitions (optional setup step)."""

from kafka import KafkaAdminClient
from kafka.admin import NewTopic
from kafka.errors import TopicAlreadyExistsError

from config import BOOTSTRAP_SERVERS, TOPIC_NAME


def main() -> None:
    admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP_SERVERS)
    topic = NewTopic(
        name=TOPIC_NAME,
        num_partitions=3,
        replication_factor=1,
    )

    try:
        admin.create_topics([topic])
        print(f"Created topic '{TOPIC_NAME}' with 3 partitions.")
    except TopicAlreadyExistsError:
        print(f"Topic '{TOPIC_NAME}' already exists.")
    finally:
        admin.close()


if __name__ == "__main__":
    main()
