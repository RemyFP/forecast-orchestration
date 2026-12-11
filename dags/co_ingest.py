"""co_ingest: a new CDPHE delivery in raw/inbox/ → checked → in place as co_flu_hosp.csv.

Every morning a sensor waits for a CSV in raw/inbox/ (until the evening; no file that
day is "skipped", not "failed"). The delivery is checked (columns, dates, not older
than the current file), the current file is archived and the new one moved into
place, which updates the co_delivery asset and starts co_weekly.
"""

from __future__ import annotations

import pendulum
from airflow.sdk import DAG, task

from forecasting import ingest, readiness, settings
from forecasting.assets import CO_DELIVERY

with DAG(
    dag_id="co_ingest",
    description="Move a new CDPHE delivery from the inbox into place",
    schedule="0 7 * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="America/Denver"),
    catchup=False,
    max_active_runs=1,
    tags=["colorado", "restricted"],
    doc_md=__doc__,
):

    @task.sensor(poke_interval=15 * 60, timeout=14 * 3600, mode="reschedule", soft_fail=True)
    def wait_for_delivery() -> bool:
        return bool(ingest.inbox_files(readiness.load_co_spec(settings.NW_CONFIG)))

    @task
    def check_delivery() -> str:
        spec = readiness.load_co_spec(settings.NW_CONFIG)
        return str(ingest.check_delivery(spec))

    @task(outlets=[CO_DELIVERY])
    def archive_and_replace(new: str) -> None:
        from pathlib import Path
        spec = readiness.load_co_spec(settings.NW_CONFIG)
        ingest.archive_and_replace(spec, Path(new))

    # check_delivery must wait for the sensor: run at 07:00 on an empty inbox it would
    # fail the run. Its return value (the checked path) is what archive_and_replace moves.
    checked = check_delivery()
    wait_for_delivery() >> checked
    archive_and_replace(checked)
