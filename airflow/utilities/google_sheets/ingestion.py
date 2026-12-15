"""Load every tab of a Google Sheet into the raw layer as Parquet."""

import logging
import os
import re
import tempfile
from datetime import datetime, timezone
from pathlib import Path

import gspread
import pyarrow as pa
import pyarrow.parquet as pq

from utilities import aws
from utilities.google_sheets import config

log = logging.getLogger(__name__)


def slug(text):
    """Safe folder name. Applies to S3 paths only, never to the data."""
    return re.sub(r"[^a-z0-9]+", "_", text.lower()).strip("_") or "untitled"


def to_table(rows, source):
    """All values stay as text; headers are kept unless blank or repeated."""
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
    return pa.table(columns, names=[*names, "_loaded_at", "_source"])


def load_sheet(sheet_id):
    """Load all tabs of one spreadsheet."""
    bucket = os.environ["S3_BUCKET_NAME"]
    key_info = aws.get_secret(aws.DEST_CONN_ID, config.SECRET_NAME)
    client = gspread.service_account_from_dict(key_info, scopes=config.SCOPES)
    spreadsheet = client.open_by_key(sheet_id)
    s3 = aws.s3_client(aws.DEST_CONN_ID)
    loaded = 0

    for tab in spreadsheet.worksheets():
        rows = tab.get_all_values()
        if len(rows) < 2:
            log.warning("%s / %s: no data rows, skipped", spreadsheet.title, tab.title)
            continue
        table = to_table(rows, f"{spreadsheet.title}/{tab.title}")
        key = f"{config.DEST_ROOT}/{slug(spreadsheet.title)}/{slug(tab.title)}.parquet"
        with tempfile.TemporaryDirectory() as workdir:
            path = Path(workdir) / "tab.parquet"
            pq.write_table(table, path, compression="snappy")
            s3.upload_file(str(path), bucket, key)
        log.info("%d rows -> s3://%s/%s", table.num_rows, bucket, key)
        loaded += 1

    if not loaded:
        raise RuntimeError(f"No data found in spreadsheet {spreadsheet.title!r}")
