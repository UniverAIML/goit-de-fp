"""Етап 4. Airflow DAG: послідовний запуск landing_to_bronze -> bronze_to_silver -> silver_to_gold.

Кожна Spark job запускається через SparkSubmitOperator з підключенням spark-default.
Шляхи до скриптів рахуються від розташування цього файлу (у docker-compose папка part2_batch
змонтована як dags folder). Підключення spark-default (master local[*]) створює docker/airflow-start.sh.
"""

import os
from datetime import datetime

from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

JOBS_DIR = os.path.dirname(os.path.abspath(__file__))
SPARK_CONN_ID = "spark-default"

with DAG(
    dag_id="project_solution",
    description="Final project, part 2: multi-hop batch data lake (landing -> bronze -> silver -> gold)",
    start_date=datetime(2024, 8, 4),
    schedule_interval=None,
    catchup=False,
    # Усі запуски пишуть в ті самі шари data lake, тому паралельні runs заборонені
    max_active_runs=1,
    tags=["final_project"],
) as dag:

    landing_to_bronze = SparkSubmitOperator(
        task_id="landing_to_bronze",
        application=os.path.join(JOBS_DIR, "landing_to_bronze.py"),
        conn_id=SPARK_CONN_ID,
        verbose=1,
    )

    bronze_to_silver = SparkSubmitOperator(
        task_id="bronze_to_silver",
        application=os.path.join(JOBS_DIR, "bronze_to_silver.py"),
        conn_id=SPARK_CONN_ID,
        verbose=1,
    )

    silver_to_gold = SparkSubmitOperator(
        task_id="silver_to_gold",
        application=os.path.join(JOBS_DIR, "silver_to_gold.py"),
        conn_id=SPARK_CONN_ID,
        verbose=1,
    )

    landing_to_bronze >> bronze_to_silver >> silver_to_gold
