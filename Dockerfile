FROM apache/airflow:3.3.2

# Install on the resource needed
USER root
RUN apt-get update && apt-get install -y --no-install-recommends \
    netcat-openbsd \
    && rm -rf /var/lib/apt/lists/*

USER airflow
WORKDIR /opt/airflow

# Install only essential packages (Airflow already has many)
RUN pip install --no-cache-dir \
    "apache-airflow==${AIRFLOW_VERSION}" \
    "psycopg[binary]==3.3.10" \
    pyarrow \
    psycopg2-binary==2.9.13 \
    boto3==1.44.23 \
    awswrangler==3.18.0 \
    pandas==3.1.2 \
    dbt-core==1.10.15 \
    dbt-redshift==1.9.5 \
    google-api-python-client==2.204.1 \
    python-dotenv==1.2.4 \
    gspread==6.2.1 \
    oauth2client==4.1.3

RUN python -m venv /home/airflow/dbt-venv \
 && /home/airflow/dbt-venv/bin/pip install --no-cache-dir "dbt-core==1.12.8" "dbt-redshift==1.11.2"
ENV DBT_BIN=/home/airflow/dbt-venv/bin/dbt
# Copy your code
COPY --chown=airflow:root airflow/dags /opt/airflow/dags
COPY --chown=airflow:root airflow/utilities /opt/airflow/utilities
COPY --chown=airflow:root cdebite_dbt /opt/airflow/cdebite_dbt
ENV PYTHONPATH=/opt/airflow

EXPOSE 8080
