# forecast-orchestration

Airflow DAGs that run the weekly flu forecasts on this machine. Web UI:
<http://localhost:8080>.

| DAG | When | What |
|---|---|---|
| `co_ingest` | daily, 7 AM MT: waits for a file in the inbox | checks a new CDPHE delivery, archives the current one, moves the new one into place |
| `co_weekly` | when `co_ingest` updates the delivery, or by hand | the Colorado forecasts, two runs: `latest` and `lagged` |
| `hub_weekly` | Wednesdays 8 AM MT: waits for the hub's update | the Flu MetroCast hub forecasts of the ODE and renewal-Rt, validated and submitted |

### What you add by hand

Only the Colorado delivery. Save the CDPHE download, under any name, as the only CSV in
`RestrictedData/neural-walk-ode-forecast/raw/inbox/`.

Everything else is downloaded by the DAGs: the hub's target data, NSSP, gridMET and the
CDPH dashboard. The CA restricted file (`[ca]` in the ODE's `restricted.toml`) is updated
outside these DAGs, earlier in the week. `hub_weekly` uses it as it is on Wednesday.

### Where the outputs go

`RD` = `~/Work/Forecasting/RestrictedData`. `<origin>` is an ISO week (`2026-W49`).
`<ref>` is the reference date, origin + 7 days (`2026-12-12`). The `RD` folders are the
`[paths]` of each run's config. The `lagged` run of `co_weekly` uses the `out_lag1`
folders instead of `out` (see Setup, step 2).

| DAG | Output | Where |
|---|---|---|
| `co_ingest` | current delivery | `RD/neural-walk-ode-forecast/raw/co_flu_hosp.csv` |
| | replaced deliveries | `RD/neural-walk-ode-forecast/raw/archive/co_flu_hosp_through_<date>.csv` |
| `co_weekly` | weekly counts (CO and CA) | `RD/neural-walk-ode-forecast/work/counts.parquet` |
| | ODE season trajectories | `RD/neural-walk-ode-forecast/out/forecasts_season/<origin>.parquet` |
| | renewal-Rt forecast | `RD/renewal_rt/out/forecasts/<origin Saturday>.parquet` |
| | **CO ensemble**: all models, ensembles, samples, figures, run log | `RD/co_ensemble/out/weekly/<ref>/` (microhub alone: `RD/co_ensemble/out/microhub/`) |
| `hub_weekly` | hub files both models read | `~/Work/Forecasting/hub-snapshots/<ref>/` (`SNAPSHOT` names the commit) |
| | ODE ED file, `qc_report.txt`, `qc_fan_charts.html` | `neural-walk-ode-forecast/data/weekly/<ref>/` |
| | ODE CA rows; CO forecast | `RD/neural-walk-ode-forecast/out/hub/CU-NeuralWalkODE/`; `.../out/forecasts/<origin>.parquet` |
| | **ODE submitted file** (ED + CA) | `RD/neural-walk-ode-forecast/out/hub/merged/CU-NeuralWalkODE/<ref>-CU-NeuralWalkODE.parquet` |
| | **renewal-Rt submitted file**, `qc_report.txt`, `forecast_plot.png` | `renewal-rt-forecast/weekly_runs/<ref>/` |
| | **PRs** | reichlab/flu-metrocast, from the fork's branches `CU-NeuralWalkODE-<ref>` and `epiENGAGE-renewal_rt-<ref>` |

Both `co_weekly` and `hub_weekly` also refresh the ODE's public inputs:
- `neural-walk-ode-forecast/data/raw/`: gridMET `*.nc` (both DAGs), plus
  `nssp_flu_ed.parquet` and `hub/` (`hub_weekly` only);
- `neural-walk-ode-forecast/data/processed/`: `climate_weekly.parquet` and
  `ed_proxy.parquet`.

The task logs are in `[logging] base_log_folder`, under `RD`.

The models live in their own repositories (neural-walk-ode-forecast, renewal-rt-forecast,
co-flu-ensemble). The DAGs only call their `make` targets, in order, with the same `ORIGIN`.
This repository holds no data. Only `hub_weekly` submits: it opens the hub PRs.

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
resolve_origins → gridmet → covariates → restricted-prepare ─┬─ latest: ODE season ┬→ co-weekly
                                                             │          renewal-Rt ┘
                                                             └─ lagged: (the same, own configs)
```

**Origins.** Both come from the newest `lab_collection_date` among the rows
`restricted-prepare` keeps: Colorado residents, `test_result` positive, dates not in the
future.
- `latest` is the last Saturday on or before that date, as an ISO week. A Monday delivery
  through Mon Dec 7 gives Sat Dec 5, `2026-W49`.
- `lagged` is a week earlier, `2026-W48`.

**Shared steps.** `gridmet`, `covariates` and `restricted-prepare` run once, because both
runs read the files they write. After that, each run uses its own configs. `gridmet` and
the weather are described under the hub run: both DAGs share the same task.

**ODE.** Only `restricted-forecast-season` runs, because the ensemble reads the ODE's
season trajectories. `restricted-forecast`, with its CA hub file, belongs to the Wednesday
hub run.

**Rerunning a week by hand.** Trigger `co_weekly` with these parameters:
- `origin`: the latest run's week, e.g. `2026-W45`;
- `variants`: one run or both.

A rerun uses the current delivery, not the one you had that week. The archive keeps the
old deliveries.

## The weekly hub run

`hub_weekly` starts on Wednesdays at 8 AM MT.

```
resolve_week ─┬─ gridmet ──────────────────────────────┐
              └─ wait_for_hub → snapshot_hub ─┬─ ode: targets ─┴─ covariates → forecast → qc ─┬→ validate → submit
                                              │       └─ restricted_prepare ┐                 │
                                              │          (covariates also) ─┴→ restricted_forecast
                                              └─ renewal_rt: data → forecast → qc ─┬→ validate → submit
                                                                                   └→ plot
```

**Week.** The origin is the last Saturday before the run's day: Wed Dec 9 gives Sat Dec 5,
`2026-W49`. The reference date is a week later, Dec 12. Both are passed to the models, so
a run that ends on the weekend keeps its week.

**Waiting for the hub.** `wait_for_hub` reads the hub's `latest-data.csv` every 10 minutes,
for up to 2 days. It passes once at least half the "Flu ED visits pct" locations have data
through the origin. Only the hub's NSSP commit ("Weekly target-data update", usually
between 8 AM and noon MT) does that. The NC and Utah commits come separately, and NYC and
Utah run a week behind. If the update never comes, the task fails after 2 days.

**One copy of the hub files.** `snapshot_hub` downloads the hub files once, all from the
same commit, to `~/Work/Forecasting/hub-snapshots/<reference date>/`. The `SNAPSHOT` file
there records the commit. Both models copy their files from this folder (`--hub-from`)
instead of downloading their own. NSSP, gridMET and the ED proxy are used only by the ODE,
so they're fetched once.

**Weather.** `gridmet` downloads the gridMET files while `wait_for_hub` waits. `covariates`
then builds the weather from the files on disk (`--skip-download`).
- If the files were already downloaded after the origin week, by either DAG, `gridmet`
  does nothing.
- A failed download fails `gridmet`, after 3 retries 20 minutes apart. To go on with the
  files on disk, mark it "success". `covariates` warns about stale weather (or, without
  `force`, stops if it's more than 2 weeks stale).

**Defaults.** These can be changed when triggering by hand:
- `force` (on): the repositories' stale-data checks warn instead of stopping the run.
- `push` (on): `submit` opens the PR. Off, it's a dry run that prints the git and gh
  commands.

**Validation and submission.** Each model has separate `validate` and `submit` tasks.
- `validate` runs the hub's own check (hubValidations, in R). For the ODE, it first
  rebuilds the merged ED + CA file (merge-hub), and schema errors there also stop it.
- Both models fail `validate` on a closed submission window too, i.e. a late file. Hub
  maintainers can still accept one, so it's a typical finding to override.
- If a finding doesn't matter, mark `validate` as "success" in the UI. `submit` then runs
  without validating again (`SKIP_VALIDATION=1`).
- A failed `qc` can't be overridden this way. Both repositories refuse to submit a file
  whose QC failed.
- Both models submit through the same fork (`../flu-metrocast`). Each `validate` and
  `submit` task holds a lock on it (`lockf`), so only one runs at a time.

**Rerunning a week.** Trigger `hub_weekly` with:
- `origin`: the week, e.g. `2026-W49`;
- `wait_for_hub` off;
- `models`: one model or both.

The rerun uses the hub as it is now, not as it was that week.

**Restricted data.** The ODE's CA rows come from `restricted.toml` (`[forecast] hub = true`)
and the `[ca]` file as it is on Wednesday. The DAG doesn't check that file's date.

**Running beside co_weekly.** Both DAGs run their model tasks in the `forecasting` pool,
which has 2 slots.
- The steps that write the ODE's shared files take both slots, so they run alone:
  `gridmet`, `targets`, `covariates`, `restricted_prepare`. These files are gridMET, NSSP,
  the hub files, the weather, the ED proxy and the restricted counts.
- Every other task takes one slot.
- So a file is never written while another task runs, and at most 2 model tasks run at
  once across both DAGs.
- The pool works task by task. A hub step can still run between two co_weekly steps, and
  the reverse. That's harmless: `restricted_prepare` rebuilds the same CO counts from the
  same delivery.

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

### 3. Create the pool

`co_weekly` and `hub_weekly` both run their model tasks in the `forecasting` pool. Create
it once, before either DAG runs next. Airflow may be running or stopped:

```bash
make -C ~/Work/Forecasting/forecast-orchestration pool
```

The target sets `AIRFLOW_HOME=~/Work/airflow`, the one `start_airflow.sh` uses
(`AIRFLOW_HOME_DIR=…` to change it). The `pool` target lives in this repository's Makefile,
not in `~/Work/airflow`. Don't call `airflow pools set` in a plain shell: without
`AIRFLOW_HOME`, the CLI uses `~/airflow` and a different, new database. The target ends by
listing the pools, so check that `forecasting` has 2 slots.

The pool is stored in Airflow's database, so it survives restarts and upgrades. Run
`make pool` again only:
- after a new database (`airflow db reset`, or a new `AIRFLOW_HOME`);
- to change the number of slots (edit `POOL_SLOTS` in `settings.py` to match).

Without the pool, the UI shows a "non-existent pool" warning, and the model tasks wait in
"scheduled" forever.

### 4. Start Airflow from your own terminal

`start_airflow.sh` is fine. The tasks inherit Airflow's environment, which affects these
things:

- **PATH.** It must include `uv`, `make`, `Rscript`, `git` and `gh`. A login terminal has
  them. A `launchd` service does not unless you set PATH in it.
- **GitHub.** `hub_weekly` pushes to your fork and opens PRs with `gh`. Make sure
  `gh auth status` shows you logged in, and that the fork (`../flu-metrocast`) has the
  remotes `origin` (yours) and `upstream` (reichlab).
- **Claude Code.** The forecasting scripts and this repository's readers refuse to run
  in a Claude Code session (`CLAUDECODE` set). Never start Airflow from a shell Claude
  Code opened.

## Running Airflow in the background

[launchd/local.airflow.plist](launchd/local.airflow.plist) runs `start_airflow.sh` as a
launchd agent:
- it starts at login and restarts if it stops;
- its PATH reaches `uv`, `make`, `Rscript`, `git` and `gh`;
- its console output goes to `RestrictedData/airflow_logs/standalone.log`.

When the Mac wakes or Airflow starts, the scheduler starts the most recent missed run of
`co_ingest` and of `hub_weekly` (`catchup=False`: one run, not one per missed day). A
`hub_weekly` run started late still forecasts the week of the Wednesday it was due.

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
- the origin rules (CO deliveries and the hub week);
- the delivery checks;
- archive and replace;
- the hub readiness check and the snapshot (the downloads are replaced by fake files);
- the gridMET freshness rule;
- the DAGs' imports, task order, the config and week each step uses, the fork lock and the
  pool.

The readers use only the Python standard library, so Airflow needs no extra packages.
