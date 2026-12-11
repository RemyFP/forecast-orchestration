# forecast-orchestration

Airflow DAGs that run the weekly flu forecasts on this machine. Web UI:
<http://localhost:8080>.

| DAG | When | What |
|---|---|---|
| `co_ingest` | daily, 7 AM MT: waits for a file in the inbox | checks a new CDPHE delivery, archives the current one, moves the new one into place |
| `co_weekly` | when `co_ingest` updates the delivery, or by hand | the Colorado forecasts, two runs: `latest` and `lagged` |

The models live in their own repositories (neural-walk-ode-forecast, renewal-rt-forecast,
co-flu-ensemble). The DAGs only call their `make` targets, in order, with the same `ORIGIN`.
Nothing here holds data, and nothing is submitted.

## The weekly Colorado run

1. Save the CDPHE download, under any name, to
   `RestrictedData/neural-walk-ode-forecast/raw/inbox/`.
2. `co_ingest` (polling every 15 minutes until 9 PM) checks it:
   - one CSV in the inbox;
   - the columns of `[co]` in the ODE's `restricted.toml`;
   - not older than the current `co_flu_hosp.csv`.

   It then moves the current file to `raw/archive/co_flu_hosp_through_<its newest date>.csv`
   and puts the new one in its place.
3. That starts `co_weekly`:

```
resolve_origins → covariates → restricted-prepare ─┬─ latest: ODE season ┬→ co-weekly
                                                   │          renewal-Rt ┘
                                                   └─ lagged: (the same, own configs)
```

**Origins.** Both come from the newest `lab_collection_date` among the rows
`restricted-prepare` keeps: Colorado residents, `test_result` positive, dates not in the
future.
- `latest` is the last Saturday on or before that date, as an ISO week. A Monday delivery
  through Mon Dec 7 gives Sat Dec 5, `2026-W49`.
- `lagged` is a week earlier, `2026-W48`.

**Shared steps.** `covariates` and `restricted-prepare` run once, because both runs read
the files they write. After that, each run uses its own configs.

**ODE.** Only `restricted-forecast-season` runs, because the ensemble reads the ODE's
season trajectories. `restricted-forecast`, with its CA hub file, belongs to the Wednesday
hub run.

**Rerunning a week by hand.** Trigger `co_weekly` with these parameters:
- `origin`: the latest run's week, e.g. `2026-W45`;
- `variants`: one run or both.

A rerun uses the current delivery, not the one you had that week. The archive keeps the
old deliveries.

## Setup

### 1. Point Airflow at the DAGs

In `$AIRFLOW_HOME/airflow.cfg`, either:

- `[core] dags_folder = /Users/rfp437/Work/Forecasting/forecast-orchestration/dags`, or
- for several projects, one DAG bundle each (see "Several projects" below).

Set `[logging] base_log_folder` under `RestrictedData/`. Task logs capture what the
restricted scripts print.

### 2. The lagged run's configs

Make three copies, next to the originals:

**`neural-walk-ode-forecast/restricted_lag1.toml`**
- `[paths] out_dir` → `.../neural-walk-ode-forecast/out_lag1`
- Keep `work_dir` the same, so both runs share `counts.parquet`.
- `[forecast] hub = false`

**`renewal_rt/restricted_lag1.toml`**
- `[paths] out_dir` → `.../renewal_rt/out_lag1`
- Keep `counts` the same.

**`co_ensemble/co_ensemble_lag1.toml`**
- `[paths] out_dir` → `.../co_ensemble/out_lag1`
- `[paths] work_dir` → `.../co_ensemble/work_lag1`
- `[inputs] ode_dir` → `.../neural-walk-ode-forecast/out_lag1/forecasts_season`
- `[inputs] rt_dir` → `.../renewal_rt/out_lag1/forecasts`

The fitted models stay in the original `out` folders. Link them, so a re-fit reaches both runs:

```bash
RD=~/Work/Forecasting/RestrictedData
mkdir -p $RD/neural-walk-ode-forecast/out_lag1 $RD/renewal_rt/out_lag1
ln -s $RD/neural-walk-ode-forecast/out/model    $RD/neural-walk-ode-forecast/out_lag1/model
ln -s $RD/neural-walk-ode-forecast/out/backtest $RD/neural-walk-ode-forecast/out_lag1/backtest
ln -s $RD/renewal_rt/out/backtest               $RD/renewal_rt/out_lag1/backtest
mkdir -p $RD/neural-walk-ode-forecast/raw/inbox
```

Paths are in [dags/forecasting/settings.py](dags/forecasting/settings.py).

### 3. Start Airflow from your own terminal

`start_airflow.sh` is fine. The tasks inherit Airflow's environment, which affects two
things:

- **PATH.** It must include `uv`, `make` and `Rscript`. A login terminal has them. A
  `launchd` service does not unless you set PATH in it.
- **Claude Code.** The forecasting scripts and this repository's readers refuse to run
  in a Claude Code session (`CLAUDECODE` set). Never start Airflow from a shell Claude
  Code opened.

## Running Airflow in the background

[launchd/local.airflow.plist](launchd/local.airflow.plist) runs `start_airflow.sh` as a
launchd agent:
- it starts at login and restarts if it stops;
- its PATH reaches `uv`, `make` and `Rscript`;
- its console output goes to `RestrictedData/airflow_logs/standalone.log`.

When the Mac wakes or Airflow starts, the scheduler starts the most recent missed
`co_ingest` run (`catchup=False`: one run, not one per missed day).

Stop the Airflow you started in a terminal first (Ctrl-C), then:

```bash
cp launchd/local.airflow.plist ~/Library/LaunchAgents/
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/local.airflow.plist
```

| To | Run |
|---|---|
| Open the web UI | <http://localhost:8080> (`[api] port` in `airflow.cfg`) |
| Check it's running and healthy | `make status` (the launchd agent, then each Airflow component) |
| Restart it (after editing `airflow.cfg`) | `launchctl kickstart -k gui/$(id -u)/local.airflow` |
| Stop it until the next login | `launchctl bootout gui/$(id -u)/local.airflow` |
| Remove it | the line above, then `rm ~/Library/LaunchAgents/local.airflow.plist` |

After editing the plist, copy it again, then `bootout` and `bootstrap`.

`standalone.log` only grows. Empty it now and then: `: > .../airflow_logs/standalone.log`.

A sleeping Mac runs nothing. `caffeinate -is` in `start_airflow.sh` prevents idle sleep
and, on power, system sleep. Closing the lid usually still sleeps it.

## Several projects in one Airflow

Keep one Airflow (one `AIRFLOW_HOME`, one scheduler) and give each project its own DAG
bundle in `airflow.cfg`. Airflow puts each bundle's folder on the import path, so helper
packages need names that are unique across projects (here: `forecasting`).

```ini
[dag_processor]
dag_bundle_config_list = [
        {
            "name": "forecasting",
            "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
            "kwargs": {"path": "/Users/rfp437/Work/Forecasting/forecast-orchestration/dags"}
        },
        {
            "name": "other-project",
            "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
            "kwargs": {"path": "/Users/rfp437/Work/other-project/dags"}
        }
    ]
```

## Tests

```bash
make test
```

The tests run in Airflow's environment plus pytest (`AIRFLOW_PY`, default
`~/Work/airflow/.venv/bin/python`), on synthetic data only. They cover:
- the origin rules;
- the delivery checks;
- archive and replace;
- the DAGs' imports, task order and the config each run uses.

The readers use only the Python standard library, so Airflow needs no extra packages.
