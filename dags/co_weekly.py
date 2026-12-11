"""co_weekly: the Colorado forecasts for a delivery, two runs a week.

- latest: ORIGIN = the last Saturday the delivery covers;
- lagged: a week earlier, leaving out the newest week, still filling in.

Starts when co_ingest updates the delivery, or by hand ("Trigger" with `origin`,
the latest run's ISO week, to rerun a past week; `variants` picks the runs).

    resolve_origins → gridmet → covariates → restricted-prepare ─┬─ latest: ODE season ┬→ co-weekly
                                                                 │          renewal-Rt ┘
                                                                 └─ lagged: (the same, own configs)

Shared steps run once: they write files both runs read. Only the ODE's season
trajectories are made (`restricted-forecast-season`): that is what the ensemble reads.
`restricted-forecast` and the CA hub file belong to the Wednesday hub run. Nothing
here is submitted.

`gridmet` refreshes the weather unless hub_weekly already did this week; a failed
download fails it after 3 retries (mark it "success" to go on with the files on disk).
Every model task runs in the `forecasting` pool, shared with hub_weekly; the steps
that write files hub_weekly reads too take the whole pool and run alone.
"""

from __future__ import annotations

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param, TaskGroup, get_current_context, task

from forecasting import readiness, settings, tasks
from forecasting.assets import CO_DELIVERY


def make(task_id: str, repo, target: str, origin: str, exclusive: bool = False,
         **config) -> BashOperator:
    """`make <target>` in ``repo`` with ORIGIN and config overrides (CONFIG_R=…), in the
    shared pool (``exclusive``: all of it, for a step that writes files hub_weekly reads).
    VIRTUAL_ENV is Airflow's own; the repositories' `uv run` must not see it.
    No XCom: it would store the command's last output line, which can describe
    restricted data, in Airflow's database, outside the restricted folder."""
    args = " ".join([f"ORIGIN={origin}", *(f"{k}={v}" for k, v in config.items())])
    return BashOperator(task_id=task_id, cwd=str(repo), do_xcom_push=False,
                        pool=settings.POOL, pool_slots=settings.POOL_SLOTS if exclusive else 1,
                        bash_command=f"unset VIRTUAL_ENV; make {target} {args}")


def origin_of(variant: str) -> str:
    return f"{{{{ ti.xcom_pull(task_ids='resolve_origins', key='{variant}') }}}}"


with DAG(
    dag_id="co_weekly",
    description="Colorado forecasts (microhub, ODE, renewal-Rt, ensemble) for a delivery",
    schedule=[CO_DELIVERY],
    start_date=pendulum.datetime(2026, 12, 1, tz="America/Denver"),
    catchup=False,
    max_active_runs=1,
    # Each model step is heavy and the runs share one machine.
    max_active_tasks=2,
    params={
        # Nullable: the trigger form submits an empty field as null, which a plain
        # "string" rejects.
        "origin": Param(None, type=["null", "string"],
                        description="The latest run's origin, e.g. 2026-W49 or 2026-12-05. "
                                    "Empty: from the delivery's newest date."),
        "variants": Param(["latest", "lagged"], type="array",
                          items={"type": "string", "enum": [v.name for v in settings.VARIANTS]},
                          # Shown as a multi-select in the trigger form.
                          examples=[v.name for v in settings.VARIANTS],
                          description="Which runs to make."),
    },
    tags=["colorado", "restricted"],
    doc_md=__doc__,
):

    @task(multiple_outputs=True)
    def resolve_origins() -> dict[str, str]:
        params = get_current_context()["params"]
        return readiness.resolve_origins(settings.NW_CONFIG, settings.VARIANTS,
                                         origin=params["origin"] or "")

    latest = origin_of("latest")
    # The weather from the files `gridmet` refreshed.
    covariates = make("covariates", settings.NW_REPO, "covariates", latest, exclusive=True,
                      ARGS="--skip-download")
    prepare = make("restricted_prepare", settings.NW_REPO, "restricted-prepare", latest,
                   exclusive=True, CONFIG_R=settings.NW_CONFIG)
    resolve_origins() >> tasks.gridmet("resolve_origins", "latest") >> covariates >> prepare

    for v in settings.VARIANTS:
        with TaskGroup(v.name):

            @task.short_circuit(task_id="selected")
            def selected(variant=v) -> bool:
                if variant.name not in get_current_context()["params"]["variants"]:
                    return False
                missing = [str(p) for p in variant.configs if not p.exists()]
                if missing:
                    raise FileNotFoundError(f"{variant.name}: missing configs {missing}")
                return True

            origin = origin_of(v.name)
            ode = make("ode_season", settings.NW_REPO, "restricted-forecast-season", origin,
                       CONFIG_R=v.nw_config)
            rt = make("renewal_rt", settings.RT_REPO, "restricted-forecast", origin,
                      CONFIG_R=v.rt_config)
            ensemble = make("co_weekly", settings.ENSEMBLE_REPO, "co-weekly", origin,
                            CONFIG_E=v.ensemble_config)
            prepare >> selected() >> [ode, rt] >> ensemble
