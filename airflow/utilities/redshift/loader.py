"""COPY Parquet files from the data lake into Redshift raw tables through the Data API.

Raw tables are created from the Parquet schema of the files, so their columns always match
the files (COPY maps Parquet columns by position). A schema change fails the load loudly
instead of silently dropping or shifting columns.
"""

import io
import logging
import re
import time

import pyarrow as pa
import pyarrow.parquet as pq

from utilities import aws
from utilities.redshift import config

log = logging.getLogger(__name__)

DT_PATTERN = re.compile(r"/dt=(\d{4}-\d{2}-\d{2})/")
NAME_PATTERN = re.compile(r"^[a-z_][a-z0-9_]*$")
FILES_PER_BATCH = 15  # 2 statements per file; the Data API allows 40 per batch


# ---------- pure helpers ----------


def literal(value):
    if "\\" in value:
        raise ValueError(f"Backslash not allowed in {value!r}")
    return "'" + value.replace("'", "''") + "'"


def arrow_to_redshift(t):
    kinds = pa.types
    if kinds.is_boolean(t):
        return "boolean"
    if kinds.is_integer(t):
        if kinds.is_signed_integer(t):
            return {8: "smallint", 16: "smallint", 32: "integer", 64: "bigint"}[t.bit_width]
        return {8: "smallint", 16: "integer", 32: "bigint", 64: "decimal(20,0)"}[t.bit_width]
    if kinds.is_floating(t):
        return "real" if t.bit_width <= 32 else "double precision"
    if kinds.is_decimal(t):
        return f"decimal({min(t.precision, 38)},{t.scale})"
    if kinds.is_string(t) or kinds.is_large_string(t):
        return "varchar(65535)"
    if kinds.is_timestamp(t):
        return "timestamp"  # timezone-aware values are stored as UTC
    if kinds.is_date(t):
        return "date"
    if kinds.is_nested(t):
        return "super"
    raise TypeError(f"No Redshift type for Arrow type {t}")


def check_schema(schema):
    for name in schema.names:
        if not NAME_PATTERN.match(name):
            raise ValueError(f"Column name {name!r} must be lower snake_case")
    if "_loaded_at" not in schema.names:
        raise ValueError("Files must contain _loaded_at (added at ingestion)")


def create_table_sql(table, schema):
    cols = ",\n  ".join(f'"{f.name}" {arrow_to_redshift(f.type)}' for f in schema)
    return f'create table {config.SQL_SCHEMA}."{table}" (\n  {cols}\n)'


def copy_sql(table, source_uri, role_arn, schema):
    options = "FORMAT AS PARQUET"
    if any(arrow_to_redshift(f.type) == "super" for f in schema):
        options += " SERIALIZETOJSON"
    return (
        f'copy {config.SQL_SCHEMA}."{table}" from {literal(source_uri)} '
        f"iam_role {literal(role_arn)} {options}"
    )


def parquet_objects(objects):
    return [o for o in objects if o["Key"].endswith(".parquet")]


def select_snapshot(objects, prefix):
    """Latest dt= folder if the layout has one, otherwise every file under the prefix."""
    files = parquet_objects(objects)
    dts = {m.group(1) for o in files if (m := DT_PATTERN.search(o["Key"]))}
    if not dts:
        return files, prefix
    latest = max(dts)
    marker = f"/dt={latest}/"
    return [o for o in files if marker in o["Key"]], f"{prefix}dt={latest}/"


def file_id(obj):
    return f"{obj['Key']}|{obj['ETag'].strip(chr(34))}"


def new_files(objects, loaded_ids):
    fresh = [o for o in parquet_objects(objects) if file_id(o) not in loaded_ids]
    return sorted(fresh, key=lambda o: o["Key"])


def chunks(items, size):
    for i in range(0, len(items), size):
        yield items[i : i + size]


# ---------- Redshift Data API ----------


class DataApi:
    def __init__(self, client, workgroup, database, secret_arn, poll_seconds=2, timeout=1800):
        self.client = client
        self.target = {"WorkgroupName": workgroup, "Database": database, "SecretArn": secret_arn}
        self.poll_seconds = poll_seconds
        self.timeout = timeout

    def _wait(self, statement_id):
        deadline = time.monotonic() + self.timeout
        while True:
            desc = self.client.describe_statement(Id=statement_id)
            status = desc["Status"]
            if status == "FINISHED":
                return desc
            if status in ("FAILED", "ABORTED"):
                raise RuntimeError(f"Redshift statement {status}: {desc.get('Error')}")
            if time.monotonic() > deadline:
                self.client.cancel_statement(Id=statement_id)
                raise TimeoutError(f"Redshift statement {statement_id} timed out")
            time.sleep(self.poll_seconds)

    def execute(self, sql):
        statement = self.client.execute_statement(Sql=sql, **self.target)
        return statement["Id"], self._wait(statement["Id"])

    def batch(self, sqls):
        """Run the statements in one transaction: all succeed or none are applied."""
        statement = self.client.batch_execute_statement(Sqls=list(sqls), **self.target)
        self._wait(statement["Id"])

    def query(self, sql):
        statement_id, desc = self.execute(sql)
        if not desc.get("HasResultSet"):
            return []
        rows, token = [], None
        while True:
            args = {"Id": statement_id}
            if token:
                args["NextToken"] = token
            page = self.client.get_statement_result(**args)
            for record in page["Records"]:
                rows.append([None if f.get("isNull") else next(iter(f.values())) for f in record])
            token = page.get("NextToken")
            if not token:
                return rows


# ---------- loading ----------


def read_schema(s3, bucket, key):
    body = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
    return pq.read_schema(io.BytesIO(body))


def list_objects(s3, bucket, prefix):
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix)
    return [obj for page in pages for obj in page.get("Contents", [])]


CREATE_SCHEMA_SQL = f"create schema if not exists {config.SQL_SCHEMA}"
CREATE_LOAD_LOG_SQL = (
    f"create table if not exists {config.SQL_SCHEMA}.{config.LOG_TABLE} ("
    "table_name varchar(128), s3_key varchar(1024), etag varchar(64), "
    "loaded_at timestamp default getdate())"
)


def prepare(api):
    api.execute(CREATE_SCHEMA_SQL)
    api.execute(CREATE_LOAD_LOG_SQL)


def ensure_table(api, table, schema):
    check_schema(schema)
    existing = [
        row[0]
        for row in api.query(
            "select column_name from information_schema.columns "
            f"where table_schema = '{config.SCHEMA}' and table_name = {literal(table)} "
            "order by ordinal_position"
        )
    ]
    if not existing:
        api.execute(create_table_sql(table, schema))
    elif existing != schema.names:
        raise RuntimeError(
            f"{config.SQL_SCHEMA}.{table} columns differ from the files.\n"
            f"table: {existing}\nfiles: {schema.names}\n"
            "Drop the raw table and rerun if the change is intended."
        )


def row_count(api, table):
    return int(api.query(f'select count(*) from {config.SQL_SCHEMA}."{table}"')[0][0])


def load_snapshot(spec, s3, api, bucket, role_arn):
    table = spec["table"]
    files, source_prefix = select_snapshot(list_objects(s3, bucket, spec["prefix"]), spec["prefix"])
    if not files:
        raise RuntimeError(f"No Parquet files under s3://{bucket}/{spec['prefix']}")
    schema = read_schema(s3, bucket, files[0]["Key"])
    ensure_table(api, table, schema)
    uri = f"s3://{bucket}/{source_prefix}"
    # One transaction: readers never see an empty or half-loaded table
    api.batch(
        [f'delete from {config.SQL_SCHEMA}."{table}"', copy_sql(table, uri, role_arn, schema)]
    )
    rows = row_count(api, table)
    log.info("%s: reloaded from %s -> %d rows", table, uri, rows)
    return {"table": table, "source": uri, "files": len(files), "rows_in_table": rows}


def load_new_files(spec, s3, api, bucket, role_arn):
    table = spec["table"]
    objects = list_objects(s3, bucket, spec["prefix"])
    if not parquet_objects(objects):
        raise RuntimeError(f"No Parquet files under s3://{bucket}/{spec['prefix']}")
    loaded = {
        f"{r[0]}|{r[1]}"
        for r in api.query(
            f"select s3_key, etag from {config.SQL_SCHEMA}.{config.LOG_TABLE} "
            f"where table_name = {literal(table)}"
        )
    }
    fresh = new_files(objects, loaded)
    if not fresh:
        log.info("%s: no new files", table)
        return {"table": table, "files": 0}
    schema = read_schema(s3, bucket, fresh[0]["Key"])
    ensure_table(api, table, schema)
    for group in chunks(fresh, FILES_PER_BATCH):
        sqls = []
        for obj in group:
            etag = obj["ETag"].strip('"')
            sqls.append(copy_sql(table, f"s3://{bucket}/{obj['Key']}", role_arn, schema))
            sqls.append(
                f"insert into {config.SQL_SCHEMA}.{config.LOG_TABLE} (table_name, s3_key, etag) "
                f"values ({literal(table)}, {literal(obj['Key'])}, {literal(etag)})"
            )
        api.batch(sqls)  # a file is logged only if its COPY committed
    rows = row_count(api, table)
    log.info("%s: loaded %d new files -> %d rows in table", table, len(fresh), rows)
    return {"table": table, "files": len(fresh), "rows_in_table": rows}


def load_table(spec, s3, api, bucket, role_arn):
    if spec["mode"] == "snapshot":
        return load_snapshot(spec, s3, api, bucket, role_arn)
    return load_new_files(spec, s3, api, bucket, role_arn)


def connect():
    """Build clients from Airflow connections and environment settings."""
    cfg = config.settings()
    s3 = aws.s3_client(aws.DEST_CONN_ID)
    client = aws.redshift_data_client(aws.DEST_CONN_ID, cfg["region"])
    api = DataApi(client, cfg["workgroup"], cfg["database"], cfg["secret_arn"])
    return s3, api, cfg["bucket"], cfg["copy_role_arn"]


def run_load(spec):
    """Entry point for the Airflow task: load one raw table described by spec."""
    s3, api, bucket, role_arn = connect()
    return load_table(spec, s3, api, bucket, role_arn)
