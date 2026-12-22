"""Load the lake into Redshift raw, then run the dbt models and tests on it."""

from datetime import timedelta

import pendulum
from airflow.sdk import dag, task

from utilities.redshift import config


@dag(
    dag_id="s3_to_redshift_raw",
    schedule="0 3 * * *",  # after the ingestion DAGs; the load is idempotent, so reruns are safe
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=3)},
    tags=["cde-capstone"],
)
def s3_to_redshift_raw():
    @task
    def prepare():
        from utilities.redshift import loader

        _, api, _, _ = loader.connect()
        loader.prepare(api)

    @task(max_active_tis_per_dag=3, execution_timeout=timedelta(minutes=45))
    def load_table(spec: dict):
        from utilities.redshift import loader

        s3, api, bucket, role_arn = loader.connect()
        return loader.load_table(spec, s3, api, bucket, role_arn)

    @task(retries=1, execution_timeout=timedelta(minutes=20))
    def dbt_build():
        """Runs only after every table loaded; a failed dbt test fails the task."""
        from utilities.dbt import runner

        runner.run_build()

    prepare() >> load_table.expand(spec=config.table_specs()) >> dbt_build()


s3_to_redshift_raw()
