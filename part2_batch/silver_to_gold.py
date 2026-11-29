"""Етап 3. Silver -> Gold.

1. Зчитує silver/athlete_bio та silver/athlete_event_results.
2. Приводить height і weight до числового типу, відкидає рядки без чисельних значень.
3. Робить join за athlete_id.
4. Для кожної комбінації sport, medal, sex, country_noc рахує середні weight і height.
5. Додає колонку timestamp з часом виконання.
6. Записує результат у gold/avg_stats.
"""

import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

DATA_LAKE_DIR = os.getenv("DATA_LAKE_DIR", ".")
SILVER_DIR = os.path.join(DATA_LAKE_DIR, "silver")
GOLD_DIR = os.path.join(DATA_LAKE_DIR, "gold")

# Ціле або дробове число. Перевірка регуляркою перед cast, бо "nan" кастується в NaN,
# а за увімкненого ANSI-режиму (Spark 4) cast нечислового рядка падає з помилкою.
NUMBER_PATTERN = r"^[0-9]+(\.[0-9]+)?$"


def to_double(col_name):
    col = F.trim(F.col(col_name).cast("string"))
    return F.when(col.rlike(NUMBER_PATTERN), col.cast("double"))


def main():
    spark = SparkSession.builder.appName("SilverToGold").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    # Етап 3.1: читання двох таблиць із silver
    bio = spark.read.parquet(os.path.join(SILVER_DIR, "athlete_bio"))
    events = spark.read.parquet(os.path.join(SILVER_DIR, "athlete_event_results"))

    # Етап 3.2: weight і height -> double, рядки без чисельних значень відкидаються
    bio = (
        bio.select(
            "athlete_id",
            "sex",
            "country_noc",
            to_double("height").alias("height"),
            to_double("weight").alias("weight"),
        )
        .dropna(subset=["height", "weight"])
    )

    # Етап 3.3: join за athlete_id. country_noc беремо з біографії (країна атлета),
    # тому однойменну колонку з результатів змагань не вибираємо.
    joined = events.select("athlete_id", "sport", "medal").join(bio, on="athlete_id", how="inner")

    # Етап 3.4-3.5: середні weight і height для кожної комбінації + timestamp
    gold = (
        joined.groupBy("sport", "medal", "sex", "country_noc")
        .agg(
            F.avg("weight").alias("avg_weight"),
            F.avg("height").alias("avg_height"),
        )
        .withColumn("timestamp", F.current_timestamp())
    )

    # Етап 3.6: запис у gold/avg_stats
    output_path = os.path.join(GOLD_DIR, "avg_stats")
    gold.write.mode("overwrite").parquet(output_path)
    print(f"Saved {gold.count()} rows to {output_path}")

    gold.show()

    spark.stop()


if __name__ == "__main__":
    main()
