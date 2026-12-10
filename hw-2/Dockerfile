# Airflow + dbt в отдельном виртуальном окружении,
# чтобы зависимости dbt не конфликтовали с constraints Airflow.
FROM apache/airflow:2.10.5-python3.12

USER root
RUN python -m venv /opt/dbt-venv && chown -R airflow: /opt/dbt-venv
USER airflow

COPY requirements.txt /tmp/requirements.txt
RUN /opt/dbt-venv/bin/pip install --no-cache-dir -r /tmp/requirements.txt \
 && /opt/dbt-venv/bin/dbt --version
