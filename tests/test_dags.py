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
    assert set(dagbag.dag_ids) == {"co_ingest", "co_weekly", "hub_weekly"}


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
    assert dag.get_task("resolve_origins").downstream_task_ids == {"gridmet"}
    assert dag.get_task("gridmet").downstream_task_ids == {"covariates"}
    assert dag.get_task("covariates").downstream_task_ids == {"restricted_prepare"}
    assert "--skip-download" in dag.get_task("covariates").bash_command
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
    assert len(tasks) == 3 + 3 * len(settings.VARIANTS)  # gridmet (task.bash) included
    assert not any(t.do_xcom_push for t in tasks)


# ── hub_weekly ───────────────────────────────────────────────────────────────

def _down(dag, task_id):
    return dag.get_task(task_id).downstream_task_ids


def test_hub_weekly_waits_for_the_hub_then_snapshots_once(dagbag):
    dag = dagbag.dags["hub_weekly"]
    assert dag.get_task("wait_for_hub").upstream_task_ids == {"resolve_week"}
    assert dag.get_task("snapshot_hub").upstream_task_ids == {"resolve_week", "wait_for_hub"}
    assert _down(dag, "snapshot_hub") == {"ode.selected", "renewal_rt.selected"}
    assert _down(dag, "wait_for_hub") == {"snapshot_hub"}


def test_hub_weekly_ode_order(dagbag):
    dag = dagbag.dags["hub_weekly"]
    assert _down(dag, "ode.selected") == {"ode.targets"}
    assert _down(dag, "ode.targets") == {"ode.covariates", "ode.restricted_prepare"}
    assert _down(dag, "ode.covariates") == {"ode.forecast", "ode.restricted_forecast"}
    assert dag.get_task("ode.covariates").upstream_task_ids == {"ode.targets", "gridmet"}
    # gridMET needs no hub data: it runs while the sensor waits.
    assert dag.get_task("gridmet").upstream_task_ids == {"resolve_week"}
    assert _down(dag, "ode.forecast") == {"ode.qc"}
    assert dag.get_task("ode.restricted_forecast").upstream_task_ids == {
        "ode.covariates", "ode.restricted_prepare"}
    assert dag.get_task("ode.validate").upstream_task_ids == {"ode.qc", "ode.restricted_forecast"}
    assert dag.get_task("ode.submit").upstream_task_ids == {"ode.validate"}


def test_hub_weekly_renewal_order(dagbag):
    dag = dagbag.dags["hub_weekly"]
    assert _down(dag, "renewal_rt.selected") == {"renewal_rt.data"}
    assert _down(dag, "renewal_rt.data") == {"renewal_rt.forecast"}
    assert _down(dag, "renewal_rt.forecast") == {"renewal_rt.qc"}
    assert _down(dag, "renewal_rt.qc") == {"renewal_rt.validate", "renewal_rt.plot"}
    assert dag.get_task("renewal_rt.submit").upstream_task_ids == {"renewal_rt.validate"}


def test_hub_weekly_commands(dagbag):
    dag = dagbag.dags["hub_weekly"]
    cmd = {t.task_id: str(getattr(t, "bash_command", "")) for t in dag.tasks}
    # Both models read the snapshot instead of downloading the hub files.
    assert "--hub-from {{ ti.xcom_pull(task_ids='snapshot_hub') }}" in cmd["ode.targets"]
    assert "--hub-from {{ ti.xcom_pull(task_ids='snapshot_hub') }}" in cmd["renewal_rt.data"]
    # --force by default, from the param.
    assert "params.force" in cmd["ode.targets"] and "FORCE=" in cmd["renewal_rt.data"]
    assert dag.params["force"] is True
    # Every model step gets the run's week, never the repositories' own default.
    ode = [c for t, c in cmd.items() if t.startswith("ode.") and c]
    rt = [c for t, c in cmd.items() if t.startswith("renewal_rt.") and c]
    assert all("key='origin'" in c for c in ode)
    assert all("key='reference_date'" in c for c in rt)
    # submit does not validate again; validate never pushes.
    for m in ("ode", "renewal_rt"):
        assert 'SKIP_VALIDATION="1"' in cmd[f"{m}.submit"] and "params.push" in cmd[f"{m}.submit"]
        assert "PUSH" not in cmd[f"{m}.validate"] and "SKIP_VALIDATION" not in cmd[f"{m}.validate"]
    assert "make restricted-submit" in cmd["ode.validate"]
    assert "--skip-download" in cmd["ode.covariates"]
    assert f'CONFIG_R="{settings.NW_CONFIG}"' in cmd["ode.restricted_forecast"]


def test_hub_fork_tasks_hold_the_lock(dagbag):
    dag = dagbag.dags["hub_weekly"]
    # (gridmet, a @task.bash, has its command only at run time.)
    locked = {t.task_id for t in dag.tasks
              if str(settings.HUB_FORK_LOCK) in str(getattr(t, "bash_command", ""))}
    assert locked == {"ode.validate", "ode.submit", "renewal_rt.validate", "renewal_rt.submit"}


def test_hub_weekly_tasks_store_no_output(dagbag):
    from airflow.providers.standard.operators.bash import BashOperator
    tasks = [t for t in dagbag.dags["hub_weekly"].tasks if isinstance(t, BashOperator)]
    assert len(tasks) == 1 + 8 + 6  # gridmet (task.bash) included
    assert not any(t.do_xcom_push for t in tasks)


def test_hub_weekly_params(dagbag):
    from airflow.sdk import Param
    params = dagbag.dags["hub_weekly"].params
    for value in (None, "2026-W48"):
        Param(value, **params.get_param("origin").schema).resolve()
    assert params["models"] == ["ode", "renewal_rt"]


# ── The pool both DAGs share ────────────────────────────────────────────────

# The steps that write the ODE's shared files (gridMET, NSSP and hub files, climate,
# ED proxy, restricted counts): they take the whole pool, so nothing else runs beside them.
EXCLUSIVE = {
    "co_weekly": {"gridmet", "covariates", "restricted_prepare"},
    "hub_weekly": {"gridmet", "ode.targets", "ode.covariates", "ode.restricted_prepare"},
}


@pytest.mark.parametrize("dag_id", sorted(EXCLUSIVE))
def test_model_tasks_share_the_pool(dagbag, dag_id):
    from airflow.providers.standard.operators.bash import BashOperator
    tasks = [t for t in dagbag.dags[dag_id].tasks if isinstance(t, BashOperator)]
    assert all(t.pool == settings.POOL for t in tasks)
    whole = {t.task_id for t in tasks if t.pool_slots == settings.POOL_SLOTS}
    assert whole == EXCLUSIVE[dag_id]
    assert all(t.pool_slots == 1 for t in tasks if t.task_id not in whole)
