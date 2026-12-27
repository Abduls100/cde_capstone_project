"""Daily ingestion of every CDEBite source into the raw layer of the S3 data lake.

Graph (one task per table, sheet or telemetry folder):

    supabase/export_<table>        -\\
    s3_telemetry/copy_<folder>     ---> all_sources_landed  (updates the RAW_LAYER asset)
    google_sheets/load_sheet_<n>   -/

The three sources run in parallel and do not depend on each other, so one failing source
does not stop the others. all_sources_landed runs only if every task succeeded; it then
marks the RAW_LAYER asset as updated, which starts the s3_to_redshift_raw DAG.

The work itself lives in airflow/utilities/; this file only decides what runs and when.
"""

from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG
from airflow.sdk.definitions.taskgroup import TaskGroup

from utilities.alerts import notify_failure
from utilities.assets import RAW_LAYER
from utilities.google_sheets import config as sheets_config
from utilities.google_sheets import ingestion as sheets
from utilities.s3 import config as telemetry_config
from utilities.s3 import ingestion as telemetry
from utilities.supabase import config as supabase_config
from utilities.supabase import ingestion as supabase

# Settings every task gets unless it overrides them
default_args = {
    "owner": "data-engineering",
    "retries": 3,  # try again before failing: most errors are network blips
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,  # wait 2, 4, 8 minutes between attempts
    "max_retry_delay": timedelta(minutes=15),
    "on_failure_callback": notify_failure,  # email once the last retry has failed
}

with DAG(
    dag_id="cdebite_ingestion",
    description="Supabase, S3 telemetry and Google Sheets -> S3 raw layer",
    schedule="@daily",  # once a day, at midnight UTC
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,  # do not run the missed days since start_date
    max_active_runs=1,  # never two runs at the same time
    default_args=default_args,
    tags=["cde-capstone", "ingestion"],
) as dag:
    # ---------- 1. Supabase (Postgres): a full copy of each table ----------
    with TaskGroup(group_id="supabase") as supabase_group:
        for table in supabase_config.TABLES:
            PythonOperator(
                task_id=f"export_{table}",
                python_callable=supabase.export_table,
                # {{ dag_run.run_after | ds }} becomes the run date, e.g. 2026-12-27.
                # It names the dt= folder, so a rerun of the same day overwrites its files.
                op_kwargs={"table": table, "run_date": "{{ dag_run.run_after | ds }}"},
                execution_timeout=timedelta(minutes=30),
            )

    # ---------- 2. Source S3 bucket: copy only new or changed telemetry files ----------
    with TaskGroup(group_id="s3_telemetry") as telemetry_group:
        for prefix in telemetry_config.SOURCE_PREFIXES:
            folder = prefix.rstrip("/").split("/")[-1]  # "cdebite/app_events/" -> "app_events"
            PythonOperator(
                task_id=f"copy_{folder}",
                python_callable=telemetry.copy_prefix,
                op_kwargs={"prefix": prefix},
                execution_timeout=timedelta(hours=3),
            )

    # ---------- 3. Google Sheets: every tab of each spreadsheet ----------
    # The spreadsheet IDs come from the GOOGLE_SHEET_IDS environment variable.
    # If it is empty, Airflow shows this file as broken, which is the alert we want.
    with TaskGroup(group_id="google_sheets") as sheets_group:
        for number, sheet_id in enumerate(sheets_config.get_sheet_ids(), start=1):
            PythonOperator(
                task_id=f"load_sheet_{number}",  # the log names the spreadsheet title
                python_callable=sheets.load_sheet,
                op_kwargs={"sheet_id": sheet_id},
                execution_timeout=timedelta(minutes=15),
            )

    # ---------- 4. Join: runs only when every task above succeeded ----------
    all_sources_landed = EmptyOperator(
        task_id="all_sources_landed",
        outlets=[RAW_LAYER],  # success here starts the s3_to_redshift_raw DAG
    )

    [supabase_group, telemetry_group, sheets_group] >> all_sources_landed
