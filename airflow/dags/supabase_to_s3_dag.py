"""Daily full export of the Supabase tables to the raw layer."""

from datetime import timedelta

import pendulum
from airflow.sdk import dag, get_current_context, task


@dag(
    dag_id="supabase_to_s3",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,  # full reload: past dates cannot be recreated
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["cde-capstone"],
)
def supabase_to_s3():
    @task(execution_timeout=timedelta(hours=1))
    def export_tables():
        # Imported here so parsing the DAG does not load heavy libraries
        from utilities.supabase import ingestion

        run_date = get_current_context()["dag_run"].run_after.strftime("%Y-%m-%d")
        ingestion.export_tables(run_date)

    export_tables()


supabase_to_s3()
