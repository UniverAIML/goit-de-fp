"""Етап 2. Bronze -> Silver.

Для кожної таблиці:
1. Зчитує bronze/{table} (parquet).
2. Приводить height/weight до double і чистить текст у всіх текстових колонках (UDF clean_text).
3. Видаляє дублікати рядків.
4. Записує результат у silver/{table}.
"""

import os
import re

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import udf
from pyspark.sql.types import StringType

TABLES = ["athlete_bio", "athlete_event_results"]

DATA_LAKE_DIR = os.getenv("DATA_LAKE_DIR", ".")
BRONZE_DIR = os.path.join(DATA_LAKE_DIR, "bronze")
SILVER_DIR = os.path.join(DATA_LAKE_DIR, "silver")

# Числові показники, які в CSV трапляються у вигляді рядків (наприклад, weight = "80-82").
# Їх приводимо до double ДО чистки тексту: інакше clean_text перетворить "80-82" на "8082"
# і в gold потрапить вага 8082 кг. Некоректні значення стають null.
NUMERIC_COLUMNS = ["height", "weight"]
NUMBER_PATTERN = r"^[0-9]+(\.[0-9]+)?$"


def clean_text(text):
    return re.sub(r'[^a-zA-Z0-9,.\\"\']', '', str(text))


clean_text_udf = udf(clean_text, StringType())


def main():
    spark = SparkSession.builder.appName("BronzeToSilver").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    for table in TABLES:
        # Етап 2.1: читання таблиці з bronze
        df = spark.read.parquet(os.path.join(BRONZE_DIR, table))

        # Етап 2.2 (підготовка): height/weight -> double, некоректні значення -> null
        for col_name in NUMERIC_COLUMNS:
            if col_name in df.columns:
                value = F.trim(F.col(col_name).cast("string"))
                df = df.withColumn(col_name, F.when(value.rlike(NUMBER_PATTERN), value.cast("double")))

        # Етап 2.2: чистка тексту для всіх текстових колонок
        text_columns = [field.name for field in df.schema.fields if isinstance(field.dataType, StringType)]
        for col_name in text_columns:
            df = df.withColumn(col_name, clean_text_udf(df[col_name]))

        # Етап 2.3: дедублікація рядків
        df = df.dropDuplicates()

        # Етап 2.4: запис у silver/{table}
        output_path = os.path.join(SILVER_DIR, table)
        df.write.mode("overwrite").parquet(output_path)
        print(f"Cleaned columns {text_columns}; saved {df.count()} rows to {output_path}")

        df.show()

    spark.stop()


if __name__ == "__main__":
    main()
