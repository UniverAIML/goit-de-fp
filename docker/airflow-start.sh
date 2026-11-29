#!/usr/bin/env bash
# Запуск Airflow у контейнері: міграція БД, користувач UI (AIRFLOW_ADMIN_USER / AIRFLOW_ADMIN_PASSWORD),
# підключення spark-default,
# scheduler у фоні і webserver на передньому плані.
set -euo pipefail

airflow db migrate

airflow users create --username "${AIRFLOW_ADMIN_USER:-admin}" --password "${AIRFLOW_ADMIN_PASSWORD:-admin}" \
  --firstname Admin --lastname User \
  --role Admin --email admin@example.com >/dev/null 2>&1 || true

# Spark у local mode всередині контейнера Airflow
airflow connections delete spark-default >/dev/null 2>&1 || true
airflow connections add spark-default --conn-type spark --conn-host 'local[*]'

airflow scheduler &
exec airflow webserver --port 8080
