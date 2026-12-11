"""The DAG files import, and their tasks run in the right order with the right configs.
Parses the DAGs only: no task runs."""

from pathlib import Path

import pytest

pytest.importorskip("airflow")

from forecasting import settings  # noqa: E402

DAGS = Path(__file__).resolve().parent.parent / "dags"


@pytest.fixture(scope="module")
def dagbag():
    from airflow.dag_processing.dagbag import DagBag
    return DagBag(dag_folder=str(DAGS), bundle_path=DAGS)


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}
    assert set(dagbag.dag_ids) == {"co_ingest", "co_weekly"}


def test_co_ingest_order(dagbag):
    dag = dagbag.dags["co_ingest"]
    # check_delivery waits for the sensor, so an empty inbox at 07:00 cannot fail the run.
    assert dag.get_task("wait_for_delivery").downstream_task_ids == {"check_delivery"}
    assert dag.get_task("check_delivery").upstream_task_ids == {"wait_for_delivery"}
    assert dag.get_task("check_delivery").downstream_task_ids == {"archive_and_replace"}
    assert dag.get_task("archive_and_replace").upstream_task_ids == {"check_delivery"}
    assert [o.name for o in dag.get_task("archive_and_replace").outlets] == ["co_delivery"]


def test_co_weekly_order(dagbag):
    dag = dagbag.dags["co_weekly"]
    assert dag.get_task("resolve_origins").downstream_task_ids == {"covariates"}
    assert dag.get_task("covariates").downstream_task_ids == {"restricted_prepare"}
    assert dag.get_task("restricted_prepare").downstream_task_ids == {"latest.selected",
                                                                      "lagged.selected"}
    for v in ("latest", "lagged"):
        assert dag.get_task(f"{v}.selected").downstream_task_ids == {f"{v}.ode_season",
                                                                     f"{v}.renewal_rt"}
        assert dag.get_task(f"{v}.co_weekly").upstream_task_ids == {f"{v}.ode_season",
                                                                    f"{v}.renewal_rt"}


def test_each_run_uses_its_own_configs_and_origin(dagbag):
    dag = dagbag.dags["co_weekly"]
    for v in settings.VARIANTS:
        cmds = {t: dag.get_task(f"{v.name}.{t}").bash_command
                for t in ("ode_season", "renewal_rt", "co_weekly")}
        assert f"CONFIG_R={v.nw_config}" in cmds["ode_season"]
        assert f"CONFIG_R={v.rt_config}" in cmds["renewal_rt"]
        assert f"CONFIG_E={v.ensemble_config}" in cmds["co_weekly"]
        assert all(f"key='{v.name}'" in c for c in cmds.values())


def test_the_lagged_configs_are_not_the_latest_ones():
    latest, lagged = settings.VARIANTS
    assert not set(latest.configs) & set(lagged.configs)


def test_asset_starts_co_weekly(dagbag):
    dag = dagbag.dags["co_weekly"]
    assert "co_delivery" in str(dag.timetable.asset_condition)


def test_origin_may_be_left_empty(dagbag):
    from airflow.sdk import Param
    p = dagbag.dags["co_weekly"].params.get_param("origin")
    for value in (None, "2026-W48"):
        Param(value, **p.schema).resolve()


def test_make_tasks_store_no_output(dagbag):
    from airflow.providers.standard.operators.bash import BashOperator
    tasks = [t for t in dagbag.dags["co_weekly"].tasks if isinstance(t, BashOperator)]
    assert len(tasks) == 2 + 3 * len(settings.VARIANTS)
    assert not any(t.do_xcom_push for t in tasks)
