"""Daily full export of the Supabase tables to S3 as Parquet."""
import json
import logging
import os
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pendulum
from airflow.sdk import dag, get_current_context, task

SCHEMA = "cde_capstone_project"
TABLES = ["order_items", "orders", "couriers", "payments", "restaurants", "users"]
CHUNK_SIZE = 50_000
SSM_PARAMETER = "/production/supabase/database/credentials"
log = logging.getLogger(__name__)


def build_query(conn, table):
    """Derive the Arrow schema from the table definition, not from the data."""
    import pyarrow as pa
    from psycopg import sql

    types = {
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
        "timestamptz": pa.timestamp("us", tz="UTC"),
    }
    source = sql.Identifier(SCHEMA, table)
    described = conn.execute(sql.SQL("SELECT * FROM {} LIMIT 0").format(source))
    columns, fields = [], []
    for col in described.description:
        info = conn.adapters.types.get(col.type_code)
        name = info.name if info and info.oid == col.type_code else None
        column = sql.Identifier(col.name)
        if name == "numeric" and col.precision and col.precision <= 38 and 0 <= col.scale <= col.precision:
            arrow_type = pa.decimal128(col.precision, col.scale)
        elif name in types:
            arrow_type = types[name]
        else:  # uuid, json, enum, array, unbounded numeric: lossless as text
            arrow_type = pa.string()
            column = sql.SQL("{}::text").format(column)
        columns.append(column)
        fields.append(pa.field(col.name, arrow_type))
    query = sql.SQL("SELECT {} FROM {}").format(sql.SQL(", ").join(columns), source)
    return query, pa.schema(fields)


def write_parquet(conn, table, path):
    import pyarrow as pa
    import pyarrow.parquet as pq

    query, schema = build_query(conn, table)
    total = 0
    loaded_at = datetime.now(timezone.utc)
    time_type = pa.timestamp("us", tz="UTC")
    schema = schema.append(pa.field("_loaded_at", time_type))
    with conn.cursor(name=f"cur_{table}") as cur, pq.ParquetWriter(path, schema, compression="snappy") as writer:
        cur.execute(query)
        while rows := cur.fetchmany(CHUNK_SIZE):
            arrays = [pa.array(values, type=f.type) for values, f in zip(zip(*rows), schema)]
            arrays.append(pa.array([loaded_at] * len(rows), type=time_type))
            writer.write_table(pa.Table.from_arrays(arrays, schema=schema))
            total += len(rows)
    return total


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
        # Imports, secrets and connections stay inside the task, never at parse time
        import psycopg
        from airflow.providers.amazon.aws.hooks.base_aws import AwsBaseHook
        from airflow.providers.amazon.aws.hooks.s3 import S3Hook

        bucket = os.environ["S3_BUCKET_NAME"]
        run_date = get_current_context()["dag_run"].run_after.strftime("%Y-%m-%d")

        ssm = AwsBaseHook(aws_conn_id="aws_source", client_type="ssm").get_conn()
        value = ssm.get_parameter(Name=SSM_PARAMETER, WithDecryption=True)["Parameter"]["Value"]
        secret = json.loads(value)  # never log or return this
        s3 = S3Hook(aws_conn_id="aws_dest")
        failed = []

        with psycopg.connect(
            host=secret["host"],
            port=os.getenv("DB_PORT", "5432"),
            dbname=secret["database_name"],
            user=secret["username"],
            password=secret["password"],
            sslmode=os.getenv("DB_SSLMODE", "require"),
            connect_timeout=15,
            prepare_threshold=None,
        ) as conn:
            conn.read_only = True
            conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
            with conn.transaction(), tempfile.TemporaryDirectory() as workdir:  # one snapshot
                conn.execute("SET LOCAL timezone = 'UTC'")
                conn.execute("SET LOCAL statement_timeout = 0")
                for table in TABLES:
                    try:
                        path = Path(workdir) / f"{table}.parquet"
                        with conn.transaction():  # savepoint per table
                            rows = write_parquet(conn, table, path)
                        key = f"raw/supabase/{table}/dt={run_date}/{table}.parquet"
                        s3.load_file(str(path), key, bucket_name=bucket, replace=True)
                        path.unlink()
                        log.info("%s: %d rows -> s3://%s/%s", table, rows, bucket, key)
                    except Exception:
                        log.exception("%s: export failed", table)
                        failed.append(table)

        if failed:
            raise RuntimeError(f"Failed tables: {', '.join(failed)}")

    export_tables()


supabase_to_s3()