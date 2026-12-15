"""Incremental copy of source Parquet files into the raw layer, adding load metadata."""

import logging
import os
import tempfile
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from utilities import aws
from utilities.s3 import config

log = logging.getLogger(__name__)

TIMESTAMP_UTC = pa.timestamp("us", tz="UTC")


def add_metadata(source_path, target_path, source_key):
    """Keep the data as it is; append _loaded_at and _source_key."""
    loaded_at = datetime.now(timezone.utc)
    source = pq.ParquetFile(source_path)
    schema = source.schema_arrow.append(pa.field("_loaded_at", TIMESTAMP_UTC))
    schema = schema.append(pa.field("_source_key", pa.string()))
    with pq.ParquetWriter(target_path, schema, compression="snappy") as writer:
        for i in range(source.num_row_groups):
            batch = source.read_row_group(i)
            times = pa.array([loaded_at] * len(batch), type=TIMESTAMP_UTC)
            keys = pa.array([source_key] * len(batch), type=pa.string())
            batch = batch.append_column("_loaded_at", times).append_column("_source_key", keys)
            writer.write_table(batch.cast(schema))
    return source.metadata.num_rows


def list_objects(client, bucket, prefix):
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        yield from page.get("Contents", [])


def copy_file(source, target, bucket, key):
    """Download, add metadata and upload one file. Return the row count."""
    with tempfile.TemporaryDirectory() as workdir:
        raw, out = Path(workdir) / "in.parquet", Path(workdir) / "out.parquet"
        source.download_file(config.SOURCE_BUCKET, key, str(raw))
        rows = add_metadata(raw, out, key)
        target.upload_file(str(out), bucket, config.DEST_ROOT + key)
    return rows


def copy_prefix(prefix):
    """Copy the files under a prefix that are new or changed since the last load."""
    bucket = os.environ["S3_BUCKET_NAME"]
    source = aws.s3_client(aws.SOURCE_CONN_ID)
    target = aws.s3_client(aws.DEST_CONN_ID)
    existing = list_objects(target, bucket, config.DEST_ROOT + prefix)
    loaded = {obj["Key"]: obj["LastModified"] for obj in existing}
    copied = skipped = rows = 0
    failed = []

    for obj in list_objects(source, config.SOURCE_BUCKET, prefix):
        key = obj["Key"]
        if not key.endswith(".parquet"):
            continue
        dest_key = config.DEST_ROOT + key  # same layout, so a rerun overwrites
        if dest_key in loaded and loaded[dest_key] >= obj["LastModified"]:
            skipped += 1
            continue
        try:
            rows += copy_file(source, target, bucket, key)
            copied += 1
        except Exception:
            log.exception("%s: copy failed", key)
            failed.append(key)

    log.info(
        "prefix=%r copied=%d skipped=%d failed=%d rows=%d",
        prefix,
        copied,
        skipped,
        len(failed),
        rows,
    )
    if failed:
        raise RuntimeError(f"{len(failed)} files failed, first: {failed[0]}")
    if not copied and not skipped:
        raise RuntimeError(f"No Parquet files under prefix {prefix!r}")
