"""Land every tab of the CDEBite Google Sheets in the raw layer as Parquet."""
import json
import logging
import os
import re
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pendulum
from airflow.sdk import dag, task

SECRET_NAME = "/cdebite/google/service_account"
SCOPES = ["https://www.googleapis.com/auth/spreadsheets.readonly"]
log = logging.getLogger(__name__)


def slug(text):
    """Safe folder name. Applies to S3 paths only, never to the data."""
    return re.sub(r"[^a-z0-9]+", "_", text.lower()).strip("_") or "untitled"


def to_table(rows, source):
    """All values stay as text; headers are kept unless blank or repeated."""
    import pyarrow as pa

    header, body = rows[0], rows[1:]
    names = []
    for i, name in enumerate(header):
        candidate, n = name or f"_column_{i + 1}", 2
        while candidate in names:
            candidate, n = f"{name}_{n}", n + 1
        names.append(candidate)
    columns = [pa.array([row[i] for row in body], type=pa.string()) for i in range(len(names))]
    time_type = pa.timestamp("us", tz="UTC")
    columns.append(pa.array([datetime.now(timezone.utc)] * len(body), type=time_type))
    columns.append(pa.array([source] * len(body), type=pa.string()))
    return pa.table(columns, names=names + ["_loaded_at", "_source"])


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
        ids = [i.strip() for i in os.getenv("GOOGLE_SHEET_IDS", "").split(",") if i.strip()]
        if not ids:
            raise ValueError("GOOGLE_SHEET_IDS is empty")
        return ids

    @task(execution_timeout=timedelta(minutes=15))
    def load_sheet(sheet_id: str):
        import gspread
        import pyarrow.parquet as pq
        from airflow.providers.amazon.aws.hooks.base_aws import AwsBaseHook
        from airflow.providers.amazon.aws.hooks.s3 import S3Hook

        bucket = os.environ["S3_BUCKET_NAME"]
        ssm = AwsBaseHook(aws_conn_id="aws_dest", client_type="ssm").get_conn()
        value = ssm.get_parameter(Name=SECRET_NAME, WithDecryption=True)["Parameter"]["Value"]
        client = gspread.service_account_from_dict(json.loads(value), scopes=SCOPES)

        spreadsheet = client.open_by_key(sheet_id)
        s3 = S3Hook(aws_conn_id="aws_dest")
        loaded = 0
        for tab in spreadsheet.worksheets():
            rows = tab.get_all_values()
            if len(rows) < 2:
                log.warning("%s / %s: no data rows, skipped", spreadsheet.title, tab.title)
                continue
            table = to_table(rows, f"{spreadsheet.title}/{tab.title}")
            key = f"raw/google_sheets/{slug(spreadsheet.title)}/{slug(tab.title)}.parquet"
            with tempfile.TemporaryDirectory() as workdir:
                path = Path(workdir) / "tab.parquet"
                pq.write_table(table, path, compression="snappy")
                s3.load_file(str(path), key, bucket_name=bucket, replace=True)
            log.info("%d rows -> s3://%s/%s", table.num_rows, bucket, key)
            loaded += 1
        if not loaded:
            raise RuntimeError(f"No data found in spreadsheet {spreadsheet.title!r}")

    load_sheet.expand(sheet_id=sheet_ids())


google_sheets_to_s3()