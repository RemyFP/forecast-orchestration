"""hub_weekly: the Wednesday Flu MetroCast submissions, ODE and renewal-Rt.

Starts Wednesdays at 08:00 MT. `wait_for_hub` polls the hub until its weekly NSSP
update is in (at least half the ED locations reach the origin Saturday; typically
08:00–noon MT), for up to two days. `snapshot_hub` then fetches the hub files once,
at one commit, to `hub-snapshots/<reference date>/`; both models read that copy
(`--hub-from`) instead of downloading their own.

    resolve_week ─┬─ gridmet ──────────────────────────────┐
                  └─ wait_for_hub → snapshot_hub ─┬─ ode: targets ─┴─ covariates → forecast → qc ─┬→ validate → submit
                                                  │       └─ restricted_prepare ┐                 │
                                                  │          (covariates also) ─┴→ restricted_forecast
                                                  └─ renewal_rt: data → forecast → qc ─┬→ validate → submit
                                                                                       └→ plot

- **Origin**: the last Saturday before the run's day (Wed Dec 9 → Sat Dec 5,
  2026-W49); reference date = origin + 7. Passed to both models explicitly, so a
  run that spills into the weekend keeps its week.
- **--force** is on by default (`force`): stale-data checks warn instead of stopping.
- **Covariates**: only the ODE has any. `gridmet` downloads them while the hub is
  awaited, unless an earlier run this week (co_weekly) already did. A failed download
  fails it after 3 retries; mark it "success" to go on with the files on disk.
- **validate**: the hub's own check (hubValidations, R). A finding judged harmless:
  mark the task "success" and `submit` goes on. For the ODE it also rebuilds the
  merged ED + CA file (merge-hub), whose schema errors stop it.
- **submit**: opens the PR (`push`; off = dry run). It does not validate again, but
  each repository still refuses a file whose `qc` failed.
- Validation and submission share one hub fork: they hold a lock, one at a time.
- Every model task runs in the `forecasting` pool, shared with co_weekly. The tasks
  that write files co_weekly reads too take the whole pool and run alone.

Rerun a week: "Trigger" with `origin` (ISO week or its Saturday) and `wait_for_hub`
off; `models` picks the models.
"""

from __future__ import annotations

import datetime

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param, TaskGroup, get_current_context, task

from forecasting import hub, settings, tasks

TZ = "America/Denver"
MODELS = ("ode", "renewal_rt")


def make(task_id: str, repo, target: str, *, lock: bool = False, exclusive: bool = False,
         retries: int = 0, **variables: str) -> BashOperator:
    """`make <target> VAR="value" …` in ``repo``, in the shared pool. Values may be Jinja
    templates; an empty value is unset for make's $(if …). ``lock``: wait for the hub
    fork's lock first. ``exclusive``: the whole pool, for a step that writes files the
    other DAG reads.
    VIRTUAL_ENV is Airflow's own; the repositories' `uv run` must not see it. No XCom:
    the ODE's restricted steps print about restricted data, which must not be stored in
    Airflow's database."""
    cmd = " ".join([f"make {target}", *(f'{k}="{v}"' for k, v in variables.items())])
    if lock:
        cmd = f'/usr/bin/lockf -k "{settings.HUB_FORK_LOCK}" {cmd}'
    return BashOperator(task_id=task_id, cwd=str(repo), do_xcom_push=False, retries=retries,
                        pool=settings.POOL, pool_slots=settings.POOL_SLOTS if exclusive else 1,
                        bash_command=f"unset VIRTUAL_ENV; {cmd}")


def week_value(key: str) -> str:
    return f"{{{{ ti.xcom_pull(task_ids='resolve_week', key='{key}') }}}}"


ORIGIN = week_value("origin")
REF = week_value("reference_date")
SNAPSHOT = "{{ ti.xcom_pull(task_ids='snapshot_hub') }}"
PUSH = "{{ '1' if params.push else '' }}"


with DAG(
    dag_id="hub_weekly",
    description="Flu MetroCast hub forecasts and submissions (ODE, renewal-Rt) after the "
                "Wednesday hub update",
    schedule="0 8 * * 3",
    start_date=pendulum.datetime(2026, 12, 1, tz=TZ),
    catchup=False,
    max_active_runs=1,
    # The forecasts are heavy and share one machine; the sensor holds no slot while it waits.
    max_active_tasks=2,
    params={
        "origin": Param(None, type=["null", "string"],
                        description="ISO week or its Saturday, e.g. 2026-W49 or 2026-12-05. "
                                    "Empty: the last Saturday before the run's day."),
        "models": Param(list(MODELS), type="array", items={"type": "string", "enum": list(MODELS)},
                        examples=list(MODELS), description="Which models to run."),
        "force": Param(True, type="boolean",
                       description="Go on past the repositories' stale-data checks (--force)."),
        "push": Param(True, type="boolean",
                      description="submit opens the hub PRs. Off: a dry run that prints the "
                                  "git and gh commands."),
        "wait_for_hub": Param(True, type="boolean",
                              description="Wait for the hub's update. Off: use the hub as it is."),
        "min_share": Param(hub.MIN_SHARE, type="number", minimum=0, maximum=1,
                           description="Share of hub ED locations that must reach the origin."),
    },
    tags=["hub", "restricted"],
    doc_md=__doc__,
):

    @task(multiple_outputs=True)
    def resolve_week() -> dict[str, str]:
        ctx = get_current_context()
        day = pendulum.instance(ctx["dag_run"].run_after).in_timezone(TZ).date()
        out = hub.week(day, ctx["params"]["origin"] or "")
        print(f"run day {day}: origin {out['origin']} (Saturday {out['origin_date']}), "
              f"reference date {out['reference_date']}")
        return out

    @task.sensor(poke_interval=10 * 60, timeout=48 * 3600, mode="reschedule")
    def wait_for_hub(origin_date: str) -> bool:
        params = get_current_context()["params"]
        if not params["wait_for_hub"]:
            print("wait_for_hub is off: using the hub as it is")
            return True
        try:
            cov = hub.current_coverage(datetime.date.fromisoformat(origin_date))
        except OSError as exc:  # network trouble: try again at the next poke
            print(f"hub not reachable ({exc}); next try in 10 minutes")
            return False
        print(cov)
        return cov.ready(params["min_share"])

    @task(retries=3, retry_delay=datetime.timedelta(minutes=5))
    def snapshot_hub(origin_date: str, reference_date: str) -> str:
        params = get_current_context()["params"]
        # A hub left as it is (wait_for_hub off) may not reach the origin.
        min_share = params["min_share"] if params["wait_for_hub"] else 0.0
        return str(hub.snapshot(settings.HUB_SNAPSHOTS, reference_date,
                                datetime.date.fromisoformat(origin_date), min_share))

    week = resolve_week()
    snapshot = snapshot_hub(week["origin_date"], week["reference_date"])
    wait_for_hub(week["origin_date"]) >> snapshot
    # Needs no hub data: runs while the hub is awaited.
    gridmet = tasks.gridmet("resolve_week", "origin")
    week >> gridmet

    def selected_task(model: str):
        @task.short_circuit(task_id="selected")
        def selected() -> bool:
            return model in get_current_context()["params"]["models"]
        return selected()

    with TaskGroup("ode"):
        nw = settings.NW_REPO
        force = "{{ '--force ' if params.force else '' }}"
        targets = make("targets", nw, "targets", exclusive=True, retries=2, ORIGIN=ORIGIN,
                       ARGS=force + "--hub-from " + SNAPSHOT)
        # Weather from the files `gridmet` refreshed, and the ED proxy from the new NSSP.
        cov = make("covariates", nw, "covariates", exclusive=True, ORIGIN=ORIGIN,
                   ARGS=force + "--skip-download")
        forecast = make("forecast", nw, "forecast", ORIGIN=ORIGIN)
        qc = make("qc", nw, "qc", ORIGIN=ORIGIN)
        prepare = make("restricted_prepare", nw, "restricted-prepare", exclusive=True,
                       ORIGIN=ORIGIN, CONFIG_R=str(settings.NW_CONFIG))
        restricted_forecast = make("restricted_forecast", nw, "restricted-forecast",
                                   ORIGIN=ORIGIN, CONFIG_R=str(settings.NW_CONFIG))
        # merge-hub (ED + CA rows, schema checks), then hubValidations; no push.
        validate = make("validate", nw, "restricted-submit", lock=True, ORIGIN=ORIGIN,
                        CONFIG_R=str(settings.NW_CONFIG))
        submit = make("submit", nw, "restricted-submit", lock=True, ORIGIN=ORIGIN,
                      CONFIG_R=str(settings.NW_CONFIG), SKIP_VALIDATION="1", PUSH=PUSH)

        snapshot >> selected_task("ode") >> targets >> [cov, prepare]
        gridmet >> cov >> forecast >> qc
        [cov, prepare] >> restricted_forecast
        [qc, restricted_forecast] >> validate >> submit

    with TaskGroup("renewal_rt"):
        rt = settings.RT_REPO
        data = make("data", rt, "data", retries=2, REF=REF,
                    FORCE="{{ '1' if params.force else '' }}", ARGS="--hub-from " + SNAPSHOT)
        rt_forecast = make("forecast", rt, "forecast", REF=REF)
        rt_qc = make("qc", rt, "qc", REF=REF)
        plot = make("plot", rt, "plot", REF=REF)
        rt_validate = make("validate", rt, "validate", lock=True, REF=REF)
        rt_submit = make("submit", rt, "submit", lock=True, REF=REF, SKIP_VALIDATION="1", PUSH=PUSH)

        snapshot >> selected_task("renewal_rt") >> data >> rt_forecast >> rt_qc >> [plot, rt_validate]
        rt_validate >> rt_submit
