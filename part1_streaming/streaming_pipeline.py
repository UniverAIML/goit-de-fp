"""Частина 1. End-to-End Streaming Pipeline (Kafka + PySpark).

Етапи (номери відповідають умові завдання):
  1. Зчитати фізичні показники атлетів з MySQL olympic_dataset.athlete_bio.
  2. Відфільтрувати рядки, де зріст і вага порожні або не є числами.
  3. Зчитати результати змагань з Kafka-топіку (туди їх пише mysql_to_kafka.py)
     і розібрати JSON у колонки.
  4. Об'єднати потік результатів з біологічними даними за athlete_id.
  5. Порахувати середній зріст і вагу для кожної комбінації sport, medal, sex, country_noc
     і додати timestamp розрахунку.
  6. forEachBatch: записати кожен мікробатч а) у вихідний Kafka-топік, b) у таблицю MySQL.

    python part1_streaming/streaming_pipeline.py                  # працює, доки не зупинити (Ctrl+C)
    python part1_streaming/streaming_pipeline.py --timeout 300    # зупинитися через 5 хв
    python part1_streaming/streaming_pipeline.py --available-now  # обробити все, що вже є в топіку, і завершитись
    python part1_streaming/streaming_pipeline.py --reset          # почати з нуля: видалити checkpoint
                                                                  # і очистити вихідну таблицю MySQL
"""

import argparse
import shutil

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from configs import (
    ATHLETE_BIO_TABLE,
    CHECKPOINT_DIR,
    MAX_OFFSETS_PER_TRIGGER,
    MYSQL_SOURCE_DB,
    MYSQL_TARGET_DB,
    OUTPUT_TABLE,
    TOPIC_ENRICHED_AGG,
    TOPIC_EVENT_RESULTS,
    create_spark,
    jdbc_options,
    spark_kafka_options,
)

CHECKPOINT_PATH = CHECKPOINT_DIR / "athlete_enriched_agg"

# Поля JSON-повідомлення з топіку athlete_event_results (= колонки MySQL-таблиці).
# Усі читаємо як рядки (from_json перетворює будь-яке JSON-значення на рядок без втрат),
# а потрібні колонки приводимо до чисел нижче.
EVENT_SCHEMA = StructType([
    StructField(name, StringType())
    for name in [
        "edition", "edition_id", "country_noc", "sport", "event", "result_id",
        "athlete", "athlete_id", "pos", "medal", "isTeamSport",
    ]
])

INT_PATTERN = r"^-?[0-9]+$"
NUMBER_PATTERN = r"^[0-9]+(\.[0-9]+)?$"


def safe_cast(col_name, pattern, data_type):
    """Cast лише значень, що відповідають шаблону; решта -> null.

    Перевірка регуляркою потрібна, бо "nan" кастується в NaN, а за ANSI-режиму (Spark 4)
    cast нечислового рядка завершується помилкою замість null.
    """
    col = F.trim(F.col(col_name).cast("string"))
    return F.when(col.rlike(pattern), col.cast(data_type))


def parse_args():
    parser = argparse.ArgumentParser(description="Athlete streaming pipeline")
    parser.add_argument("--timeout", type=int, default=0, help="зупинити стрім через N секунд (0 — не зупиняти)")
    parser.add_argument(
        "--reset", action="store_true",
        help="видалити checkpoint і очистити вихідну таблицю MySQL (чистий повторний запуск)",
    )
    parser.add_argument(
        "--available-now", action="store_true",
        help="обробити всі наявні в топіку повідомлення мікробатчами і завершитись",
    )
    parser.add_argument(
        "--starting-offsets", choices=["earliest", "latest"], default="earliest",
        help="звідки читати вхідний топік при першому запуску (без checkpoint)",
    )
    return parser.parse_args()


def read_athlete_bio(spark):
    # Етап 1: читання фізичних показників атлетів з MySQL
    return spark.read.format("jdbc").options(**jdbc_options(MYSQL_SOURCE_DB, ATHLETE_BIO_TABLE)).load()


def filter_athlete_bio(bio):
    # Етап 2: фільтрація — зріст і вага мають бути непорожніми числами
    return (
        bio.select(
            safe_cast("athlete_id", INT_PATTERN, "int").alias("athlete_id"),
            F.col("sex"),
            F.col("country_noc"),
            safe_cast("height", NUMBER_PATTERN, "double").alias("height"),
            safe_cast("weight", NUMBER_PATTERN, "double").alias("weight"),
        )
        .dropna(subset=["athlete_id", "height", "weight"])
    )


def read_event_results_stream(spark, starting_offsets):
    # Етап 3: читання результатів змагань з Kafka-топіку
    raw = (
        spark.readStream
        .format("kafka")
        .options(**spark_kafka_options())
        .option("subscribe", TOPIC_EVENT_RESULTS)
        .option("startingOffsets", starting_offsets)
        .option("maxOffsetsPerTrigger", MAX_OFFSETS_PER_TRIGGER)
        .option("failOnDataLoss", "false")
        .load()
    )
    # Етап 3: JSON -> DataFrame, кожне поле JSON стає окремою колонкою
    return (
        raw.select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("data"))
        .select("data.*")
        .withColumn("athlete_id", safe_cast("athlete_id", INT_PATTERN, "int"))
        .dropna(subset=["athlete_id"])
    )


def enrich_and_aggregate(events, bio):
    # Етап 4: join потоку результатів з біологічними даними за athlete_id.
    # country_noc беремо з біографії (країна атлета), тому з результатів її не вибираємо.
    enriched = events.select("athlete_id", "sport", "medal").join(bio, on="athlete_id", how="inner")

    # Етап 5: середній зріст і вага для кожної комбінації sport, medal, sex, country_noc
    # + timestamp, коли розрахунок зроблено
    return (
        enriched.groupBy("sport", "medal", "sex", "country_noc")
        .agg(
            F.avg("height").alias("avg_height"),
            F.avg("weight").alias("avg_weight"),
        )
        .withColumn("timestamp", F.current_timestamp())
    )


def write_to_kafka(df):
    # Етап 6.а): запис у вихідний Kafka-топік (значення — JSON з усіма колонками)
    (
        df.select(
            F.col("sport").cast("string").alias("key"),
            F.to_json(F.struct(*df.columns)).alias("value"),
        )
        .write
        .format("kafka")
        .options(**spark_kafka_options())
        .option("topic", TOPIC_ENRICHED_AGG)
        .save()
    )


def write_to_mysql(df):
    # Етап 6.b): запис у базу даних MySQL
    (
        df.write
        .format("jdbc")
        .options(**jdbc_options(MYSQL_TARGET_DB, OUTPUT_TABLE))
        .mode("append")
        .save()
    )


def reset_mysql_output(spark, schema):
    """Перезаписує вихідну таблицю порожнім DataFrame, щоб не змішувати результати різних запусків."""
    spark.createDataFrame([], schema).write.format("jdbc").options(
        **jdbc_options(MYSQL_TARGET_DB, OUTPUT_TABLE)
    ).mode("overwrite").save()
    print(f"Cleared {MYSQL_TARGET_DB}.{OUTPUT_TABLE}")


def foreach_batch_function(batch_df, batch_id):
    """Етап 6: FanOut кожного мікробатчу у Kafka і MySQL."""
    batch_df.persist()
    try:
        rows = batch_df.count()
        print(f"--- batch {batch_id}: {rows} aggregated rows")
        if rows == 0:
            return

        write_to_kafka(batch_df)   # Етап 6.а)
        write_to_mysql(batch_df)   # Етап 6.b)

        batch_df.show(10, truncate=False)
    finally:
        batch_df.unpersist()


def main():
    args = parse_args()
    if args.reset:
        shutil.rmtree(CHECKPOINT_PATH, ignore_errors=True)

    spark = create_spark("AthleteStreamingPipeline")

    bio = filter_athlete_bio(read_athlete_bio(spark)).cache()
    print(f"athlete_bio after filtering: {bio.count()} rows")

    events = read_event_results_stream(spark, args.starting_offsets)
    aggregated = enrich_and_aggregate(events, bio)
    if args.reset:
        reset_mysql_output(spark, aggregated.schema)

    # Етап 6: стрим даних за допомогою forEachBatch
    writer = (
        aggregated.writeStream
        .queryName("athlete_enriched_agg")
        .foreachBatch(foreach_batch_function)
        .outputMode("update")
        .option("checkpointLocation", str(CHECKPOINT_PATH))
    )
    if args.available_now:
        # Кілька мікробатчів (maxOffsetsPerTrigger) по всьому наявному входу, потім зупинка
        writer = writer.trigger(availableNow=True)
    query = writer.start()

    try:
        if args.available_now:
            query.awaitTermination()
        elif args.timeout:
            query.awaitTermination(args.timeout)
            query.stop()
        else:
            query.awaitTermination()
    except KeyboardInterrupt:
        query.stop()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
