"""Спільні налаштування частини 1: MySQL, Kafka, імена топіків і таблиць, Spark-сесія.

Уся інфраструктура локальна (docker-compose.yml). Креди не зберігаються в коді: їх беремо
зі змінних оточення або з файлу .env у корені репозиторію (див. .env.example).
"""

import os
import sys
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent
ROOT_DIR = BASE_DIR.parent

try:
    from dotenv import load_dotenv

    load_dotenv(ROOT_DIR / ".env")
except ImportError:
    pass

# --- MySQL ---
# За замовчуванням — MySQL з docker-compose, доступна з хоста; у контейнерах MYSQL_HOST=mysql
MYSQL_HOST = os.getenv("MYSQL_HOST", "localhost")
MYSQL_PORT = os.getenv("MYSQL_PORT", "3306")
MYSQL_USER = os.getenv("MYSQL_USER", "")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "")
MYSQL_SOURCE_DB = os.getenv("MYSQL_SOURCE_DB", "olympic_dataset")
# Результат етапу 6.b пишемо в окрему таблицю тієї ж бази
MYSQL_TARGET_DB = os.getenv("MYSQL_TARGET_DB", "olympic_dataset")
MYSQL_DRIVER = "com.mysql.cj.jdbc.Driver"
MYSQL_JAR = ROOT_DIR / "jars" / "mysql-connector-j-8.0.32.jar"

ATHLETE_BIO_TABLE = "athlete_bio"
ATHLETE_EVENT_RESULTS_TABLE = "athlete_event_results"
OUTPUT_TABLE = "athlete_enriched_agg"

# --- Kafka ---
# Брокер локальний (docker-compose), тому назви топіків — як в умові, без префіксів
TOPIC_EVENT_RESULTS = "athlete_event_results"
TOPIC_ENRICHED_AGG = "athlete_enriched_agg"
ALL_TOPICS = [TOPIC_EVENT_RESULTS, TOPIC_ENRICHED_AGG]

CHECKPOINT_DIR = ROOT_DIR / "checkpoints"
# Скільки повідомлень Spark бере з Kafka за один мікробатч
MAX_OFFSETS_PER_TRIGGER = int(os.getenv("MAX_OFFSETS_PER_TRIGGER", "50000"))


def jdbc_url(database):
    # allowPublicKeyRetrieval — для caching_sha2_password у MySQL 8 без SSL;
    # rewriteBatchedStatements — пакетні INSERT при записі з Spark
    return (
        f"jdbc:mysql://{MYSQL_HOST}:{MYSQL_PORT}/{database}"
        "?useSSL=false&allowPublicKeyRetrieval=true&rewriteBatchedStatements=true"
    )


def jdbc_options(database, table):
    if not MYSQL_USER:
        sys.exit("MYSQL_USER / MYSQL_PASSWORD are not set (see .env.example)")
    return {
        "url": jdbc_url(database),
        "driver": MYSQL_DRIVER,
        "dbtable": table,
        "user": MYSQL_USER,
        "password": MYSQL_PASSWORD,
    }


# --- Kafka connection ---
def bootstrap_servers():
    # localhost:9094 — Kafka з docker-compose з хоста; у контейнерах KAFKA_BOOTSTRAP_SERVERS=kafka:9092
    return os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")


def _kafka_security():
    username = os.getenv("KAFKA_USERNAME")
    if not username:
        return None
    return {
        "username": username,
        "password": os.getenv("KAFKA_PASSWORD", ""),
        "protocol": os.getenv("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT"),
        "mechanism": os.getenv("KAFKA_SASL_MECHANISM", "PLAIN"),
    }


def kafka_config():
    """Параметри для kafka-python (admin client, consumer)."""
    config = {"bootstrap_servers": bootstrap_servers().split(",")}
    security = _kafka_security()
    if security:
        config.update(
            security_protocol=security["protocol"],
            sasl_mechanism=security["mechanism"],
            sasl_plain_username=security["username"],
            sasl_plain_password=security["password"],
        )
    return config


def spark_kafka_options():
    """Ті самі параметри у форматі опцій Spark Kafka source/sink."""
    options = {"kafka.bootstrap.servers": bootstrap_servers()}
    security = _kafka_security()
    if security:
        options.update({
            "kafka.security.protocol": security["protocol"],
            "kafka.sasl.mechanism": security["mechanism"],
            "kafka.sasl.jaas.config": (
                "org.apache.kafka.common.security.plain.PlainLoginModule required "
                f'username="{security["username"]}" password="{security["password"]}";'
            ),
        })
    return options


def create_spark(app_name):
    """Spark-сесія з MySQL JDBC драйвером і Kafka-конектором тієї ж версії, що й pyspark."""
    import pyspark
    from pyspark.sql import SparkSession

    # Python-воркери Spark мають запускатись тим самим інтерпретатором (venv)
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    scala_version = "2.13" if pyspark.__version__.startswith("4") else "2.12"
    kafka_package = f"org.apache.spark:spark-sql-kafka-0-10_{scala_version}:{pyspark.__version__}"

    spark = (
        SparkSession.builder
        .appName(app_name)
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        .config("spark.jars", str(MYSQL_JAR))
        .config("spark.jars.packages", kafka_package)
        .config("spark.sql.shuffle.partitions", "4")
        # AQE у стрімінгу не підтримується, Spark вимикає його з попередженням на кожен батч
        .config("spark.sql.adaptive.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
