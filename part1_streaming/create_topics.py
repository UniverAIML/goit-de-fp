"""Створює вхідний і вихідний Kafka-топіки (якщо їх ще немає).

    python part1_streaming/create_topics.py            # створити
    python part1_streaming/create_topics.py --recreate # видалити й створити заново + скинути checkpoint стріму
"""

import argparse
import shutil
import time

from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError, UnknownTopicOrPartitionError

from configs import ALL_TOPICS, CHECKPOINT_DIR, kafka_config


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--recreate", action="store_true", help="видалити топіки перед створенням")
    parser.add_argument("--partitions", type=int, default=2)
    parser.add_argument("--replication-factor", type=int, default=1)
    args = parser.parse_args()

    admin = KafkaAdminClient(client_id="fp_topics_admin", **kafka_config())
    try:
        if args.recreate:
            # Checkpoint стріму зберігає offsets старих топіків — після перестворення він невалідний
            shutil.rmtree(CHECKPOINT_DIR, ignore_errors=True)
            existing = [t for t in ALL_TOPICS if t in admin.list_topics()]
            if existing:
                try:
                    admin.delete_topics(existing)
                    print(f"Deleted: {existing}")
                except UnknownTopicOrPartitionError:
                    pass
                # Видалення в Kafka асинхронне — чекаємо, доки топіки зникнуть
                for _ in range(30):
                    if not set(existing) & set(admin.list_topics()):
                        break
                    time.sleep(1)

        for topic in ALL_TOPICS:
            try:
                admin.create_topics([NewTopic(topic, args.partitions, args.replication_factor)])
                print(f"Created: {topic}")
            except TopicAlreadyExistsError:
                print(f"Already exists: {topic}")

        print("My topics:", sorted(t for t in admin.list_topics() if t in ALL_TOPICS))
    finally:
        admin.close()


if __name__ == "__main__":
    main()
