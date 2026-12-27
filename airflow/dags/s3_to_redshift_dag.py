"""Load the S3 raw layer into Redshift, then build and test the dbt models.

Graph:

    create_raw_schema -> create_load_log -> load_raw_tables/load_<table> (x12) -> dbt_build

This DAG has no clock schedule. It starts when the cdebite_ingestion DAG updates the
RAW_LAYER asset, i.e. only after every source landed in S3. It can also be triggered by hand.
Every step is safe to rerun: tables are replaced or appended only with files not loaded yet.
"""

from datetime import timedelta

import pendulum
from airflow.providers.amazon.aws.operators.redshift_data import RedshiftDataOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG
from airflow.sdk.definitions.taskgroup import TaskGroup

from utilities.alerts import notify_failure
from utilities.assets import RAW_LAYER
from utilities.dbt import runner
from utilities.redshift import config, loader

default_args = {
    "owner": "data-engineering",
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=15),
    "on_failure_callback": notify_failure,
}

# Connection details shared by the two Redshift SQL tasks
redshift = {
    "aws_conn_id": "aws_dest",
    "region_name": config.REGION,
    "workgroup_name": config.WORKGROUP,
    "database": config.DATABASE,
    "secret_arn": config.SECRET_ARN,  # admin password in Secrets Manager, never in code
}

with DAG(
    dag_id="s3_to_redshift_raw",
    description="S3 raw layer -> Redshift raw schema -> dbt build",
    schedule=[RAW_LAYER],  # start when the ingestion DAG has landed every source
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=4,  # at most 4 tables load at once, to keep the warehouse responsive
    default_args=default_args,
    tags=["cde-capstone", "warehouse"],
) as dag:
    # ---------- 1. Make sure the raw schema and the load log exist ----------
    # Plain SQL, so the AWS provider's RedshiftDataOperator runs it directly.
    create_raw_schema = RedshiftDataOperator(
        task_id="create_raw_schema",
        sql=loader.CREATE_SCHEMA_SQL,
        **redshift,
    )

    create_load_log = RedshiftDataOperator(
        task_id="create_load_log",
        sql=loader.CREATE_LOAD_LOG_SQL,
        **redshift,
    )

    # ---------- 2. One task per raw table ----------
    # Python is needed here: the table is created from the Parquet schema, schema changes
    # fail loudly, and telemetry files already loaded are skipped. See utilities/redshift.
    with TaskGroup(group_id="load_raw_tables") as load_raw_tables:
        for spec in config.table_specs():
            PythonOperator(
                task_id=f"load_{spec['table']}",
                python_callable=loader.run_load,
                op_kwargs={"spec": spec},
                execution_timeout=timedelta(minutes=45),
            )

    # ---------- 3. Build the dbt models and run their tests ----------
    # A failed dbt test fails this task. Python (not Bash) because the password is read
    # from Secrets Manager at run time and handed to dbt without being written anywhere.
    dbt_build = PythonOperator(
        task_id="dbt_build",
        python_callable=runner.run_build,
        retries=1,  # a dbt failure is usually a data or SQL problem; retrying rarely helps
        execution_timeout=timedelta(minutes=20),
    )

    create_raw_schema >> create_load_log >> load_raw_tables >> dbt_build
