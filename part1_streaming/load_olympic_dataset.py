"""Підготовка частини 1: наповнює локальну MySQL (olympic_dataset) таблицями athlete_bio
і athlete_event_results з CSV на FTP курсу.

Таблиці перезаписуються, тому скрипт можна запускати повторно.

    python part1_streaming/load_olympic_dataset.py
"""

import os
import tempfile

import requests

from configs import (
    ATHLETE_BIO_TABLE,
    ATHLETE_EVENT_RESULTS_TABLE,
    MYSQL_SOURCE_DB,
    create_spark,
    jdbc_options,
)

FTP_URL = "https://ftp.goit.study/neoversity/"
TABLES = [ATHLETE_BIO_TABLE, ATHLETE_EVENT_RESULTS_TABLE]


def download(table, target_dir):
    url = f"{FTP_URL}{table}.csv"
    path = os.path.join(target_dir, f"{table}.csv")
    print(f"Downloading {url}")
    response = requests.get(url, timeout=300)
    response.raise_for_status()
    with open(path, "wb") as file:
        file.write(response.content)
    return path


def main():
    spark = create_spark("LoadOlympicDataset")
    with tempfile.TemporaryDirectory() as tmp:
        for table in TABLES:
            df = (
                spark.read
                .option("header", True)
                .option("inferSchema", True)
                .option("multiLine", True)
                .option("escape", '"')
                .csv(download(table, tmp))
            )
            # athlete_event_results.csv починається з BOM
            df = df.toDF(*[c.replace("﻿", "").strip() for c in df.columns])

            df.write.format("jdbc").options(**jdbc_options(MYSQL_SOURCE_DB, table)).mode("overwrite").save()
            print(f"{MYSQL_SOURCE_DB}.{table}: {df.count()} rows loaded")
    spark.stop()


if __name__ == "__main__":
    main()
