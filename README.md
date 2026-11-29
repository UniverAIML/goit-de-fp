# goit-de-fp: фінальний проєкт Data Engineering

Проєкт складається з двох частин:

1. [part1_streaming/](part1_streaming/): End-to-End Streaming Pipeline (MySQL + Kafka + Spark Structured Streaming).
2. [part2_batch/](part2_batch/): multi-hop Batch Data Lake (FTP, Spark і Airflow).

## Інфраструктура (локально в Docker)

Усе працює локально в [docker-compose.yml](docker-compose.yml):

| Сервіс | Що це | Доступ з хоста |
|---|---|---|
| `mysql` | MySQL 8, база `olympic_dataset` | `localhost:3306` |
| `kafka` | Kafka 3.9 (KRaft, без автентифікації) | `localhost:9094` (з контейнерів `kafka:9092`) |
| `airflow` | Airflow 2.10 + PySpark 3.5 + Java 17 (Spark у local mode), `conn_id = spark-default` | http://localhost:8080 (admin / admin) |
| `app` | той самий образ для ручного запуску Spark jobs частини 1 | — |

Потрібен Docker з Compose v2.

```bash
cp .env.example .env              # креди MySQL і Airflow
docker compose up -d --build      # MySQL, Kafka, Airflow
```

Шари data lake з'являються в `./datalake`.

---

## Частина 1. End-to-End Streaming Pipeline

| Файл | Що робить |
|---|---|
| [configs.py](part1_streaming/configs.py) | Підключення до MySQL і Kafka, назви топіків і таблиць, Spark-сесія |
| [load_olympic_dataset.py](part1_streaming/load_olympic_dataset.py) | Підготовка: завантажує CSV з FTP у таблиці `olympic_dataset.athlete_bio` і `athlete_event_results` |
| [create_topics.py](part1_streaming/create_topics.py) | Створює топіки `athlete_event_results` і `athlete_enriched_agg` |
| [mysql_to_kafka.py](part1_streaming/mysql_to_kafka.py) | **Етап 3**: MySQL `athlete_event_results` → Kafka (JSON) |
| [streaming_pipeline.py](part1_streaming/streaming_pipeline.py) | **Етапи 1–6**: основний стрім |
| [read_output_topic.py](part1_streaming/read_output_topic.py) | Друкує вихідний Kafka-топік (для скриншота) |
| [show_mysql_results.py](part1_streaming/show_mysql_results.py) | Друкує вихідну таблицю MySQL (для скриншота) |

Етапи в [streaming_pipeline.py](part1_streaming/streaming_pipeline.py):

1. Читання `olympic_dataset.athlete_bio` з MySQL через JDBC.
2. Фільтрація: `height` і `weight` мають бути непорожніми числами. Значення на кшталт `80-82` або `nan` відкидаються.
3. `readStream` з Kafka-топіку. JSON розбирається через `from_json`, і кожне поле стає окремою колонкою.
4. Stream-static join з біоданими за `athlete_id`. `country_noc` береться з біографії атлета.
5. `groupBy(sport, medal, sex, country_noc)` рахує `avg_height` і `avg_weight`, далі додається `timestamp` розрахунку.
6. `foreachBatch` записує кожен мікробатч (а) у Kafka-топік `athlete_enriched_agg` і (б) у MySQL-таблицю `olympic_dataset.athlete_enriched_agg`.

Запуск:

```bash
alias run="docker compose run --rm app python"
run part1_streaming/load_olympic_dataset.py        # підготовка: CSV -> MySQL olympic_dataset
run part1_streaming/create_topics.py --recreate    # топіки + скидання checkpoint
run part1_streaming/mysql_to_kafka.py              # етап 3: MySQL -> вхідний топік
run part1_streaming/streaming_pipeline.py --reset --available-now   # усі мікробатчі, потім вихід
run part1_streaming/read_output_topic.py           # скриншот Kafka
run part1_streaming/show_mysql_results.py          # скриншот БД
```

### Скриншоти частини 1

#### Дані в MySQL (`olympic_dataset.athlete_enriched_agg`)

![MySQL](screenshots/p1_mysql.png)

#### Дані з вихідного Kafka-топіку

![Kafka](screenshots/p1_kafka.png)

---

## Частина 2. Batch Data Lake

| Файл | Що робить |
|---|---|
| [landing_to_bronze.py](part2_batch/landing_to_bronze.py) | Завантажує CSV з FTP у `landing/`, Spark зберігає його як parquet у `bronze/{table}` |
| [bronze_to_silver.py](part2_batch/bronze_to_silver.py) | Застосовує `clean_text` (UDF) до всіх текстових колонок, прибирає дублікати й пише в `silver/{table}` |
| [silver_to_gold.py](part2_batch/silver_to_gold.py) | Робить join за `athlete_id`, рахує середні `weight`/`height` для кожної комбінації `sport, medal, sex, country_noc`, додає `timestamp` і пише в `gold/avg_stats` |
| [project_solution.py](part2_batch/project_solution.py) | Airflow DAG `project_solution`: три `SparkSubmitOperator` (`conn_id='spark-default'`), які запускаються послідовно |

У `bronze_to_silver` колонки `height` і `weight` спершу приводяться до `double`, і лише потім чиститься текст. Інакше `clean_text` перетворює діапазон ваги `80-82` на `8082`.

Запуск: в Airflow UI (http://localhost:8080) натисніть Trigger для DAG `project_solution`. Те саме з консолі:

```bash
docker compose exec airflow airflow dags unpause project_solution
docker compose exec airflow airflow dags trigger project_solution
```

### Скриншоти частини 2

#### landing_to_bronze: лог із `df.show()`

![landing_to_bronze](screenshots/p2_landing_to_bronze.png)

#### bronze_to_silver: лог із `df.show()`

![bronze_to_silver](screenshots/p2_bronze_to_silver.png)

#### silver_to_gold: лог із `df.show()`

![silver_to_gold](screenshots/p2_silver_to_gold.png)

#### Граф відпрацьованого DAG

![DAG graph](screenshots/p2_dag_graph.png)
