"""Load the CDEBite Google Sheets to the raw layer."""

from datetime import timedelta

import pendulum
from airflow.sdk import dag, task

from utilities.google_sheets import config


@dag(
    dag_id="google_sheets_to_s3",
    schedule="@once",  # the source datasets are static; trigger manually to reload
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
    tags=["cde-capstone"],
)
def google_sheets_to_s3():
    @task
    def sheet_ids():
        return config.get_sheet_ids()

    @task(execution_timeout=timedelta(minutes=15))
    def load_sheet(sheet_id: str):
        from utilities.google_sheets import ingestion

        ingestion.load_sheet(sheet_id)

    load_sheet.expand(sheet_id=sheet_ids())


google_sheets_to_s3()
