"""Етап 1. Landing -> Bronze.

1. Завантажує CSV-файли athlete_bio та athlete_event_results з FTP-сервера в оригінальному форматі
   (landing/{table}.csv).
2. Spark читає кожен CSV і зберігає його у форматі parquet у bronze/{table}.

Шляхи рахуються від DATA_LAKE_DIR (за замовчуванням поточна директорія).
"""

import os

import requests
from pyspark.sql import SparkSession

TABLES = ["athlete_bio", "athlete_event_results"]
FTP_URL = "https://ftp.goit.study/neoversity/"

DATA_LAKE_DIR = os.getenv("DATA_LAKE_DIR", ".")
LANDING_DIR = os.path.join(DATA_LAKE_DIR, "landing")
BRONZE_DIR = os.path.join(DATA_LAKE_DIR, "bronze")


def download_data(table):
    """Етап 1.1: завантаження файлу з FTP-сервера в оригінальному форматі CSV."""
    downloading_url = FTP_URL + table + ".csv"
    local_file_path = os.path.join(LANDING_DIR, table + ".csv")
    print(f"Downloading from {downloading_url}")
    response = requests.get(downloading_url, timeout=300)

    # Check if the request was successful (status code 200)
    if response.status_code == 200:
        os.makedirs(LANDING_DIR, exist_ok=True)
        with open(local_file_path, "wb") as file:
            file.write(response.content)
        print(f"File downloaded successfully and saved as {local_file_path}")
    else:
        exit(f"Failed to download the file. Status code: {response.status_code}")
    return local_file_path


def main():
    spark = SparkSession.builder.appName("LandingToBronze").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    for table in TABLES:
        csv_path = download_data(table)

        # Етап 1.2: Spark читає CSV (multiLine — в описах атлетів є переноси рядків у лапках)
        df = (
            spark.read
            .option("header", True)
            .option("inferSchema", True)
            .option("multiLine", True)
            .option("escape", '"')
            .csv(csv_path)
        )
        # Файл athlete_event_results починається з BOM, який інакше потрапляє в назву першої колонки
        df = df.toDF(*[c.replace("﻿", "").strip() for c in df.columns])

        # Етап 1.3: запис у bronze/{table} у форматі parquet
        output_path = os.path.join(BRONZE_DIR, table)
        df.write.mode("overwrite").parquet(output_path)
        print(f"Saved {df.count()} rows to {output_path}")

        df.show()

    spark.stop()


if __name__ == "__main__":
    main()
