"""Етап 3 (частина 1): зчитати таблицю athlete_event_results з MySQL і записати її в Kafka-топік.

Кожен рядок таблиці стає одним JSON-повідомленням (ключ — athlete_id).

    python part1_streaming/mysql_to_kafka.py              # уся таблиця
    python part1_streaming/mysql_to_kafka.py --limit 5000 # для швидкої перевірки
"""

import argparse

from pyspark.sql import functions as F

from configs import (
    ATHLETE_EVENT_RESULTS_TABLE,
    MYSQL_SOURCE_DB,
    TOPIC_EVENT_RESULTS,
    create_spark,
    jdbc_options,
    spark_kafka_options,
)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--limit", type=int, default=0, help="записати лише перші N рядків (0 — усі)")
    args = parser.parse_args()

    spark = create_spark("MySQLToKafka")

    # Етап 3.1: читання результатів змагань з MySQL
    events = spark.read.format("jdbc").options(
        **jdbc_options(MYSQL_SOURCE_DB, ATHLETE_EVENT_RESULTS_TABLE)
    ).load()
    if args.limit:
        events = events.limit(args.limit)
    # Кешуємо, щоб не читати таблицю з MySQL повторно для show / count
    events = events.cache()

    print("athlete_event_results (MySQL):")
    events.printSchema()
    events.show(5, truncate=False)

    # Етап 3.2: запис у Kafka-топік: кожен рядок -> JSON, де поля = колонки таблиці
    messages = events.select(
        F.col("athlete_id").cast("string").alias("key"),
        F.to_json(F.struct(*events.columns)).alias("value"),
    )
    (
        messages.write
        .format("kafka")
        .options(**spark_kafka_options())
        .option("topic", TOPIC_EVENT_RESULTS)
        .save()
    )
    print(f"Sent {messages.count()} messages to topic {TOPIC_EVENT_RESULTS}")

    spark.stop()


if __name__ == "__main__":
    main()
