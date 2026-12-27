import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from utilities.google_sheets import config, ingestion
from utilities.s3.ingestion import add_metadata


def test_slug():
    assert ingestion.slug("Marketing Tracker (2026)") == "marketing_tracker_2026"
    assert ingestion.slug("***") == "untitled"


def test_to_table_names_blank_and_repeated_headers():
    table = ingestion.to_table([["a", "", "a"], ["1", "2", "3"]], "sheet/tab")
    assert table.column_names == ["a", "_column_2", "a_2", "_loaded_at", "_source"]
    assert table["a_2"].to_pylist() == ["3"]


def test_get_sheet_ids(monkeypatch):
    monkeypatch.setenv("GOOGLE_SHEET_IDS", " x, y ,")
    assert config.get_sheet_ids() == ["x", "y"]
    monkeypatch.setenv("GOOGLE_SHEET_IDS", "")
    with pytest.raises(ValueError):
        config.get_sheet_ids()


def test_add_metadata_keeps_data(tmp_path):
    source, target = tmp_path / "in.parquet", tmp_path / "out.parquet"
    original = pa.table({"id": [1, 2], "props": [{"a": 1}, {"a": 2}]})
    pq.write_table(original, source)

    assert add_metadata(source, target, "k") == 2

    result = pq.read_table(target)
    assert result.select(["id", "props"]).equals(original)
    assert result["_source_key"].to_pylist() == ["k", "k"]


def test_supabase_key_has_one_folder_per_run_date():
    from utilities.supabase import ingestion as supabase

    assert supabase.s3_key("orders", "2026-12-27") == (
        "raw/supabase/orders/dt=2026-12-27/orders.parquet"
    )
    with pytest.raises(ValueError):
        supabase.export_table("not_a_table", "2026-12-27")
