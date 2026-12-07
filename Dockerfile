
# Dockerfile

FROM apache/airflow:3.1.3

USER airflow

ENV PYTHONPATH="/opt/airflow/include"

COPY requirements.txt /requirements.txt

RUN pip install --no-cache-dir \
    -r /requirements.txt

COPY --chown=airflow:root include/meteo/ /opt/airflow/include/meteo/
COPY --chown=airflow:root dags/ /opt/airflow/dags/

WORKDIR /opt/airflow