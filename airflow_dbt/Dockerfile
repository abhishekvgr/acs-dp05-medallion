# Airflow 3.4 + an isolated dbt virtualenv.
#
# dbt and Airflow pin conflicting versions of a few libraries (protobuf, click,
# sqlparse depending on release). Rather than fight the resolver, dbt lives in
# its own venv and the DAG calls its binary directly. Same pattern Astronomer
# recommends for Cosmos' "virtualenv" execution mode.
FROM apache/airflow:3.4.1-python3.12

USER airflow

# Runtime deps for the Bronze loader (runs inside Airflow's own interpreter).
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

ARG DBT_CORE_VERSION=1.12.8
ARG DBT_POSTGRES_VERSION=1.11.0
RUN python -m venv /home/airflow/dbt-venv \
 && /home/airflow/dbt-venv/bin/pip install --no-cache-dir \
      "dbt-core==${DBT_CORE_VERSION}" "dbt-postgres==${DBT_POSTGRES_VERSION}"

ENV DBT_BIN=/home/airflow/dbt-venv/bin/dbt \
    DBT_PROFILES_DIR=/opt/airflow/dbt/dp05 \
    DBT_PROJECT_DIR=/opt/airflow/dbt/dp05
