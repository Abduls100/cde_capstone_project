"""DAG integrity: every DAG file imports, and the graphs are wired as intended.

Needs Airflow; skipped where it is not installed (the CI job dag-integrity installs it).
"""

from pathlib import Path

import pytest

pytest.importorskip("airflow.sdk")

DAG_FOLDER = Path(__file__).resolve().parents[1] / "airflow" / "dags"
SHEET_IDS = ["sheet-a", "sheet-b", "sheet-c", "sheet-d"]


@pytest.fixture(scope="module")
def dagbag(tmp_path_factory):
    mp = pytest.MonkeyPatch()
    mp.setenv("AIRFLOW_HOME", str(tmp_path_factory.mktemp("airflow_home")))
    mp.setenv("GOOGLE_SHEET_IDS", ",".join(SHEET_IDS))
    from airflow.dag_processing.dagbag import DagBag

    bag = DagBag(dag_folder=str(DAG_FOLDER), safe_mode=False)
    yield bag
    mp.undo()


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}


def test_expected_dags_only(dagbag):
    assert set(dagbag.dag_ids) == {"cdebite_ingestion", "s3_to_redshift_raw"}


def test_ingestion_has_one_task_per_table_sheet_and_folder(dagbag):
    dag = dagbag.dags["cdebite_ingestion"]
    ids = set(dag.task_ids)
    for table in ("users", "restaurants", "orders", "order_items", "payments", "couriers"):
        assert f"supabase.export_{table}" in ids
    assert {"s3_telemetry.copy_app_events", "s3_telemetry.copy_driver_gps_pings"} <= ids
    assert {f"google_sheets.load_sheet_{n}" for n in range(1, len(SHEET_IDS) + 1)} <= ids
    assert len(ids) == 6 + 2 + len(SHEET_IDS) + 1


def test_join_waits_for_every_source_and_updates_the_asset(dagbag):
    dag = dagbag.dags["cdebite_ingestion"]
    join = dag.get_task("all_sources_landed")
    sources = {t for t in dag.task_ids if t != "all_sources_landed"}
    assert join.upstream_task_ids == sources
    assert join.trigger_rule == "all_success"  # one failed source blocks the warehouse load
    assert [a.name for a in join.outlets] == ["cdebite_raw_layer"]


def test_warehouse_dag_runs_on_the_asset_the_ingestion_dag_updates(dagbag):
    from utilities.assets import RAW_LAYER

    dag = dagbag.dags["s3_to_redshift_raw"]
    assert list(dag.timetable.asset_condition.objects) == [RAW_LAYER]


def test_warehouse_order(dagbag):
    dag = dagbag.dags["s3_to_redshift_raw"]
    loads = {t for t in dag.task_ids if t.startswith("load_raw_tables.")}
    assert len(loads) == 12
    assert dag.get_task("create_load_log").upstream_task_ids == {"create_raw_schema"}
    for task_id in loads:
        assert dag.get_task(task_id).upstream_task_ids == {"create_load_log"}
    assert dag.get_task("dbt_build").upstream_task_ids == loads


def test_every_task_alerts_on_failure(dagbag):
    from utilities.alerts import notify_failure

    for dag in dagbag.dags.values():
        for task in dag.tasks:
            callbacks = task.on_failure_callback
            callbacks = callbacks if isinstance(callbacks, list) else [callbacks]
            assert notify_failure in callbacks, f"{dag.dag_id}.{task.task_id}"


def test_run_date_template_renders_a_date(dagbag):
    import pendulum

    dag = dagbag.dags["cdebite_ingestion"]
    task = dag.get_task("supabase.export_orders")
    template = task.op_kwargs["run_date"]
    run = type("Run", (), {"run_after": pendulum.datetime(2026, 12, 27, 0, 5, tz="UTC")})
    assert dag.get_template_env().from_string(template).render(dag_run=run) == "2026-12-27"
