import io

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from moto import mock_aws

from utilities.redshift import config, loader

ROLE = "arn:aws:iam::1:role/copy"
SCHEMA = pa.schema(
    [
        ("id", pa.string()),
        ("n", pa.int64()),
        ("props", pa.struct([("k", pa.int64())])),
        ("_loaded_at", pa.timestamp("us", tz="UTC")),
    ]
)


class FakeApi:
    def __init__(self, columns=None, loaded=None):
        self.columns, self.loaded = columns or [], loaded or []
        self.executed, self.batches = [], []

    def execute(self, sql):
        self.executed.append(sql)

    def batch(self, sqls):
        self.batches.append(list(sqls))

    def query(self, sql):
        if "information_schema" in sql:
            return [[c] for c in self.columns]
        if "count(*)" in sql:
            return [["7"]]
        return self.loaded


@pytest.fixture
def s3():
    with mock_aws():
        client = boto3.client("s3", region_name="eu-central-1")
        client.create_bucket(
            Bucket="lake-bucket", CreateBucketConfiguration={"LocationConstraint": "eu-central-1"}
        )
        yield client


def put(s3, key):
    buf = io.BytesIO()
    pq.write_table(SCHEMA.empty_table(), buf)
    s3.put_object(Bucket="lake-bucket", Key=key, Body=buf.getvalue())


def test_type_mapping():
    assert loader.arrow_to_redshift(pa.int64()) == "bigint"
    assert loader.arrow_to_redshift(pa.uint64()) == "decimal(20,0)"
    assert loader.arrow_to_redshift(pa.decimal128(12, 2)) == "decimal(12,2)"
    assert loader.arrow_to_redshift(pa.timestamp("us", tz="UTC")) == "timestamp"
    assert loader.arrow_to_redshift(pa.list_(pa.string())) == "super"
    with pytest.raises(TypeError):
        loader.arrow_to_redshift(pa.binary())


def test_create_and_copy_sql():
    assert '"props" super' in loader.create_table_sql("t", SCHEMA)
    sql = loader.copy_sql("t", "s3://lake-bucket/p/", ROLE, SCHEMA)
    assert sql.endswith("FORMAT AS PARQUET SERIALIZETOJSON")
    flat = pa.schema([("a", pa.string()), ("_loaded_at", pa.timestamp("us"))])
    assert "SERIALIZETOJSON" not in loader.copy_sql("t", "s3://lake-bucket/p/", ROLE, flat)


def test_schema_checks():
    with pytest.raises(ValueError):
        loader.check_schema(pa.schema([("a", pa.string())]))
    with pytest.raises(ValueError):
        loader.check_schema(pa.schema([("Bad Name", pa.string()), ("_loaded_at", pa.string())]))


def test_literal_escapes_quotes_and_rejects_backslash():
    assert loader.literal("it's") == "'it''s'"
    with pytest.raises(ValueError):
        loader.literal("a\\b")


def test_select_snapshot_takes_latest_dt():
    objs = [{"Key": f"raw/x/t/dt={d}/t.parquet"} for d in ("2026-12-01", "2026-12-13")]
    files, prefix = loader.select_snapshot(objs, "raw/x/t/")
    assert [f["Key"] for f in files] == ["raw/x/t/dt=2026-12-13/t.parquet"]
    assert prefix == "raw/x/t/dt=2026-12-13/"
    flat = [{"Key": "raw/g/t/tab.parquet"}, {"Key": "raw/g/t/_SUCCESS"}]
    assert loader.select_snapshot(flat, "raw/g/t/")[1] == "raw/g/t/"


def test_new_files_skips_loaded_and_detects_changed_etag():
    objs = [{"Key": "a.parquet", "ETag": '"1"'}, {"Key": "b.parquet", "ETag": '"2"'}]
    assert [o["Key"] for o in loader.new_files(objs, {"a.parquet|1"})] == ["b.parquet"]
    assert len(loader.new_files(objs, {"a.parquet|OLD"})) == 2


def test_snapshot_creates_table_then_replaces_in_one_batch(s3):
    put(s3, "raw/supabase/users/dt=2026-12-13/users.parquet")
    api = FakeApi()
    spec = {"table": "users", "prefix": "raw/supabase/users/", "mode": "snapshot"}
    out = loader.load_table(spec, s3, api, "lake-bucket", ROLE)
    assert api.executed[0].startswith('create table "raw"."users"')
    delete, copy = api.batches[0]
    assert delete == 'delete from "raw"."users"'
    assert "s3://lake-bucket/raw/supabase/users/dt=2026-12-13/" in copy
    assert out["rows_in_table"] == 7


def test_schema_drift_fails(s3):
    put(s3, "raw/supabase/users/dt=2026-12-13/users.parquet")
    api = FakeApi(columns=["id", "n", "_loaded_at"])
    spec = {"table": "users", "prefix": "raw/supabase/users/", "mode": "snapshot"}
    with pytest.raises(RuntimeError, match="columns differ"):
        loader.load_table(spec, s3, api, "lake-bucket", ROLE)
    assert not api.batches


def test_incremental_loads_only_new_files_and_logs_each(s3):
    for i in (1, 2, 3):
        put(s3, f"raw/s3/cdebite/app_events/day={i}/f.parquet")
    etag = s3.head_object(Bucket="lake-bucket", Key="raw/s3/cdebite/app_events/day=1/f.parquet")[
        "ETag"
    ]
    api = FakeApi(
        columns=SCHEMA.names,
        loaded=[["raw/s3/cdebite/app_events/day=1/f.parquet", etag.strip('"')]],
    )
    spec = {"table": "app_events", "prefix": "raw/s3/cdebite/app_events/", "mode": "files"}
    out = loader.load_table(spec, s3, api, "lake-bucket", ROLE)
    assert out["files"] == 2
    statements = api.batches[0]
    assert len(statements) == 4 and "day=1" not in " ".join(statements)
    assert statements[1].startswith('insert into "raw"._load_log')


def test_incremental_noop_when_everything_loaded(s3):
    put(s3, "raw/s3/cdebite/app_events/day=1/f.parquet")
    etag = s3.head_object(Bucket="lake-bucket", Key="raw/s3/cdebite/app_events/day=1/f.parquet")[
        "ETag"
    ]
    api = FakeApi(loaded=[["raw/s3/cdebite/app_events/day=1/f.parquet", etag.strip('"')]])
    spec = {"table": "app_events", "prefix": "raw/s3/cdebite/app_events/", "mode": "files"}
    assert loader.load_table(spec, s3, api, "lake-bucket", ROLE) == {
        "table": "app_events",
        "files": 0,
    }
    assert not api.batches


class FakeClient:
    def __init__(self, statuses):
        self.statuses = list(statuses)

    def execute_statement(self, **kw):
        return {"Id": "s1"}

    def describe_statement(self, Id):
        return self.statuses.pop(0)

    def get_statement_result(self, **kw):
        return {"Records": [[{"stringValue": "x"}, {"isNull": True}]]}


def test_data_api_polls_then_returns_rows():
    client = FakeClient([{"Status": "STARTED"}, {"Status": "FINISHED", "HasResultSet": True}])
    api = loader.DataApi(client, "wg", "db", "arn", poll_seconds=0)
    assert api.query("select 1") == [["x", None]]


def test_data_api_raises_on_failure():
    client = FakeClient([{"Status": "FAILED", "Error": "boom"}])
    with pytest.raises(RuntimeError, match="boom"):
        loader.DataApi(client, "wg", "db", "arn", poll_seconds=0).execute("x")


def test_specs_cover_all_twelve_tables():
    specs = config.table_specs()
    assert len(specs) == 12 and {s["mode"] for s in specs} == {"snapshot", "files"}


def test_every_statement_quotes_the_reserved_schema_name(s3):
    put(s3, "raw/supabase/users/dt=2026-12-13/users.parquet")
    api = FakeApi()
    loader.prepare(api)
    loader.load_table(
        {"table": "users", "prefix": "raw/supabase/users/", "mode": "snapshot"},
        s3,
        api,
        "lake-bucket",
        ROLE,
    )
    import re

    sqls = api.executed + [s for batch in api.batches for s in batch]
    for sql in sqls:
        assert not re.search(r"(?<![\"\w/])raw\.", sql.replace("'raw'", "")), sql
        assert not re.search(r"schema if not exists raw", sql)
