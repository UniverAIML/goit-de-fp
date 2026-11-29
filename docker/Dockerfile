# Один образ для Airflow і Spark jobs обох частин: Airflow 2.10 + Java 17 + PySpark 3.5 (local mode).
FROM apache/airflow:2.10.5-python3.12

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/default-java

USER airflow
ARG AIRFLOW_VERSION=2.10.5
RUN pip install --no-cache-dir \
        "apache-airflow==${AIRFLOW_VERSION}" \
        apache-airflow-providers-apache-spark \
        pyspark \
        kafka-python \
        requests \
        python-dotenv \
        --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-3.12.txt"

# Завантажуємо Kafka-конектор Spark під час збірки, щоб jobs не качали його при кожному запуску
RUN python -c "import pyspark; from pyspark.sql import SparkSession; \
SparkSession.builder.master('local[1]') \
.config('spark.jars.packages', 'org.apache.spark:spark-sql-kafka-0-10_2.12:' + pyspark.__version__) \
.getOrCreate().stop()"
