"""Full snapshot export of the Supabase tables to Parquet on S3."""

import logging
import os
import tempfile
from datetime import datetime, timezone
from pathlib import Path

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
from psycopg import sql

from utilities import aws
from utilities.supabase import config

log = logging.getLogger(__name__)

TIMESTAMP_UTC = pa.timestamp("us", tz="UTC")
# Anything not listed (uuid, json, enum, array) is cast to text.
ARROW_TYPES = {
    "bool": pa.bool_(),
    "int2": pa.int16(),
    "int4": pa.int32(),
    "int8": pa.int64(),
    "float4": pa.float32(),
    "float8": pa.float64(),
    "text": pa.string(),
    "varchar": pa.string(),
    "bpchar": pa.string(),
    "date": pa.date32(),
    "timestamp": pa.timestamp("us"),
    "timestamptz": TIMESTAMP_UTC,
}


def build_query(conn, table):
    """Derive the Arrow schema from the table definition, not from the data."""
    source = sql.Identifier(config.SCHEMA, table)
    described = conn.execute(sql.SQL("SELECT * FROM {} LIMIT 0").format(source))
    columns, fields = [], []
    for col in described.description:
        info = conn.adapters.types.get(col.type_code)
        name = info.name if info and info.oid == col.type_code else None
        column = sql.Identifier(col.name)
        bounded = col.precision and col.precision <= 38 and 0 <= col.scale <= col.precision
        if name == "numeric" and bounded:
            arrow_type = pa.decimal128(col.precision, col.scale)
        elif name in ARROW_TYPES:
            arrow_type = ARROW_TYPES[name]
        else:  # includes unbounded numeric: text is lossless
            arrow_type = pa.string()
            column = sql.SQL("{}::text").format(column)
        columns.append(column)
        fields.append(pa.field(col.name, arrow_type))
    query = sql.SQL("SELECT {} FROM {}").format(sql.SQL(", ").join(columns), source)
    return query, pa.schema(fields)


def write_parquet(conn, table, path):
    """Stream one table into a Parquet file and return the row count."""
    query, schema = build_query(conn, table)
    source_fields = list(schema)
    schema = schema.append(pa.field("_loaded_at", TIMESTAMP_UTC))
    loaded_at = datetime.now(timezone.utc)
    total = 0
    with (
        conn.cursor(name=f"cur_{table}") as cur,
        pq.ParquetWriter(path, schema, compression="snappy") as writer,
    ):
        cur.execute(query)
        while rows := cur.fetchmany(config.CHUNK_SIZE):
            columns = zip(zip(*rows, strict=True), source_fields, strict=True)
            arrays = [pa.array(values, type=field.type) for values, field in columns]
            arrays.append(pa.array([loaded_at] * len(rows), type=TIMESTAMP_UTC))
            writer.write_table(pa.Table.from_arrays(arrays, schema=schema))
            total += len(rows)
    return total


def connect():
    secret = aws.get_secret(aws.SOURCE_CONN_ID, config.SSM_PARAMETER)
    return psycopg.connect(
        host=secret["host"],
        port=os.getenv("DB_PORT", "5432"),
        dbname=secret["database_name"],
        user=secret["username"],
        password=secret["password"],
        sslmode=os.getenv("DB_SSLMODE", "require"),
        connect_timeout=15,
        prepare_threshold=None,
    )


def export_tables(run_date):
    """Export every table from one consistent, read-only snapshot."""
    bucket = os.environ["S3_BUCKET_NAME"]
    s3 = aws.s3_client(aws.DEST_CONN_ID)
    failed = []

    with connect() as conn:
        conn.read_only = True
        conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        with conn.transaction(), tempfile.TemporaryDirectory() as workdir:
            conn.execute("SET LOCAL timezone = 'UTC'")
            conn.execute("SET LOCAL statement_timeout = 0")
            for table in config.TABLES:
                try:
                    path = Path(workdir) / f"{table}.parquet"
                    with conn.transaction():  # savepoint per table
                        rows = write_parquet(conn, table, path)
                    key = f"{config.DEST_ROOT}/{table}/dt={run_date}/{table}.parquet"
                    s3.upload_file(str(path), bucket, key)
                    path.unlink()
                    log.info("%s: %d rows -> s3://%s/%s", table, rows, bucket, key)
                except Exception:
                    log.exception("%s: export failed", table)
                    failed.append(table)

    if failed:
        raise RuntimeError(f"Failed tables: {', '.join(failed)}")
