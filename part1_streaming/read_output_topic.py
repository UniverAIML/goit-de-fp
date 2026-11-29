"""Друкує повідомлення з вихідного Kafka-топіку athlete_enriched_agg (для скриншота).

    python part1_streaming/read_output_topic.py             # перші 30 повідомлень з початку топіку
    python part1_streaming/read_output_topic.py --max 100
"""

import argparse
import json

from kafka import KafkaConsumer

from configs import TOPIC_ENRICHED_AGG, kafka_config

COLUMNS = ["sport", "medal", "sex", "country_noc", "avg_height", "avg_weight", "timestamp"]


def fmt(value):
    if isinstance(value, float):
        return f"{value:.3f}"
    return "null" if value is None else str(value)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--max", type=int, default=30, help="скільки повідомлень вивести")
    args = parser.parse_args()

    consumer = KafkaConsumer(
        TOPIC_ENRICHED_AGG,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        consumer_timeout_ms=10000,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        **kafka_config(),
    )

    widths = [20, 8, 7, 11, 11, 11, 29]
    header = " | ".join(c.ljust(w) for c, w in zip(COLUMNS, widths))
    print(f"Topic: {TOPIC_ENRICHED_AGG}")
    print(header)
    print("-" * len(header))

    count = 0
    for message in consumer:
        row = message.value
        print(" | ".join(fmt(row.get(c)).ljust(w) for c, w in zip(COLUMNS, widths)))
        count += 1
        if count >= args.max:
            break

    consumer.close()
    print(f"\n{count} messages shown")


if __name__ == "__main__":
    main()
