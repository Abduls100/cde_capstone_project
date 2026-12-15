"""Daily incremental copy of the source telemetry files to the raw layer."""

from datetime import timedelta

import pendulum
from airflow.sdk import dag, task

from utilities.s3 import config


@dag(
    dag_id="s3_to_s3",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["cde-capstone"],
)
def s3_to_s3():
    @task(execution_timeout=timedelta(hours=3))
    def copy_prefix(prefix: str):
        from utilities.s3 import ingestion

        ingestion.copy_prefix(prefix)

    copy_prefix.expand(prefix=config.SOURCE_PREFIXES)


s3_to_s3()
