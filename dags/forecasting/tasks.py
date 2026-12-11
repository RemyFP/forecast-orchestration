"""Tasks both forecasting DAGs use. Unlike the rest of the package this imports Airflow."""

from __future__ import annotations

import datetime

from airflow.sdk import get_current_context, task

from forecasting import hub, readiness, settings


def gridmet(week_task: str, week_key: str):
    """The ODE's gridMET refresh (`make gridmet`), for the origin (an ISO week) that
    ``week_task`` pushed under ``week_key``. Nothing to do when this week's files are
    already there (the other DAG fetched them). A failed download fails the task after
    the retries; mark it "success" to go on with the files on disk."""

    @task.bash(task_id="gridmet", cwd=str(settings.NW_REPO), do_xcom_push=False,
               pool=settings.POOL, pool_slots=settings.POOL_SLOTS,
               retries=3, retry_delay=datetime.timedelta(minutes=20))
    def gridmet_task() -> str:
        origin = get_current_context()["ti"].xcom_pull(task_ids=week_task, key=week_key)
        if hub.gridmet_fresh(settings.NW_GRIDMET, readiness.parse_origin(origin)):
            return "echo 'gridMET already downloaded after the origin week: nothing to do'"
        return f'unset VIRTUAL_ENV; make gridmet ORIGIN="{origin}"'

    return gridmet_task()
