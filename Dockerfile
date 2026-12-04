# Airflow image with the MarketPulse extractor dependencies and a separate dbt virtualenv.
ARG AIRFLOW_VERSION=3.1.8
ARG PYTHON_VERSION=3.11
FROM apache/airflow:${AIRFLOW_VERSION}-python${PYTHON_VERSION}

ARG AIRFLOW_VERSION
COPY requirements.txt requirements-dbt.txt /tmp/

# Extractor deps, installed alongside the pinned Airflow version so providers keep working.
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements.txt

# dbt in its own venv (dbt and Airflow pin different versions of shared libraries).
RUN python -m venv /opt/airflow/dbt_venv \
 && /opt/airflow/dbt_venv/bin/pip install --no-cache-dir -r /tmp/requirements-dbt.txt

ENV DBT_BIN=/opt/airflow/dbt_venv/bin/dbt \
    PYTHONPATH=/opt/airflow/project \
    MARKETPULSE_PROJECT_DIR=/opt/airflow/project
