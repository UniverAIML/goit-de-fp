"""Виводить вміст вихідної таблиці MySQL athlete_enriched_agg (для скриншота)."""

from pyspark.sql import functions as F

from configs import MYSQL_TARGET_DB, OUTPUT_TABLE, create_spark, jdbc_options


def main():
    spark = create_spark("ShowMySQLResults")
    df = spark.read.format("jdbc").options(**jdbc_options(MYSQL_TARGET_DB, OUTPUT_TABLE)).load()
    print(f"SELECT * FROM {MYSQL_TARGET_DB}.{OUTPUT_TABLE};  -- {df.count()} rows")
    df.orderBy(F.col("timestamp").desc()).show(30, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
