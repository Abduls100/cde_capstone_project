"""Incrementally copy the source Parquet files into the raw layer, adding load metadata."""
import logging
import os
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pendulum
from airflow.sdk import dag, task

SOURCE_BUCKET = "cde-capstone-project"
SOURCE_PREFIXES = ["cdebite/app_events/", "cdebite/driver_gps_pings/"]
DEST_ROOT = "raw/s3/"
log = logging.getLogger(__name__)


def add_metadata(source_path, target_path, source_key):
    """Keep the data as it is; append _loaded_at and _source_key."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    loaded_at = datetime.now(timezone.utc)
    time_type = pa.timestamp("us", tz="UTC")
    source = pq.ParquetFile(source_path)
    schema = source.schema_arrow.append(pa.field("_loaded_at", time_type))
    schema = schema.append(pa.field("_source_key", pa.string()))
    with pq.ParquetWriter(target_path, schema, compression="snappy") as writer:
        for i in range(source.num_row_groups):
            batch = source.read_row_group(i)
            batch = batch.append_column("_loaded_at", pa.array([loaded_at] * len(batch), type=time_type))
            batch = batch.append_column("_source_key", pa.array([source_key] * len(batch), type=pa.string()))
            writer.write_table(batch.cast(schema))
    return source.metadata.num_rows


def list_objects(client, bucket, prefix):
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        yield from page.get("Contents", [])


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
        from airflow.providers.amazon.aws.hooks.s3 import S3Hook

        bucket = os.environ["S3_BUCKET_NAME"]
        source = S3Hook(aws_conn_id="aws_source").get_conn()
        target = S3Hook(aws_conn_id="aws_dest").get_conn()
        loaded = {o["Key"]: o["LastModified"] for o in list_objects(target, bucket, DEST_ROOT + prefix)}
        copied = skipped = rows = 0
        failed = []

        for obj in list_objects(source, SOURCE_BUCKET, prefix):
            key = obj["Key"]
            if not key.endswith(".parquet"):
                continue
            dest_key = DEST_ROOT + key  # same layout, so a rerun overwrites
            if dest_key in loaded and loaded[dest_key] >= obj["LastModified"]:
                skipped += 1
                continue
            try:
                with tempfile.TemporaryDirectory() as workdir:
                    raw, out = Path(workdir) / "in.parquet", Path(workdir) / "out.parquet"
                    source.download_file(SOURCE_BUCKET, key, str(raw))
                    rows += add_metadata(raw, out, key)
                    target.upload_file(str(out), bucket, dest_key)
                copied += 1
            except Exception:
                log.exception("%s: copy failed", key)
                failed.append(key)

        log.info("prefix=%r copied=%d skipped=%d failed=%d rows=%d", prefix, copied, skipped, len(failed), rows)
        if failed:
            raise RuntimeError(f"{len(failed)} files failed, first: {failed[0]}")
        if not copied and not skipped:
            raise RuntimeError(f"No Parquet files under prefix {prefix!r}")

    copy_prefix.expand(prefix=SOURCE_PREFIXES)


s3_to_s3()