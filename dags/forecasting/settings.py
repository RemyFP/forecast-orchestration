"""Paths of the forecasting repositories, the restricted folder and each run's configs.

Override the two roots with FORECASTING_ROOT and RESTRICTED_DATA (the tests do).
Nothing here reads a file: DAG files import it at parse time.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

FORECASTING = Path(os.environ.get("FORECASTING_ROOT", "~/Work/Forecasting")).expanduser()
RD = Path(os.environ.get("RESTRICTED_DATA", FORECASTING / "RestrictedData")).expanduser()

NW_REPO = FORECASTING / "neural-walk-ode-forecast"
RT_REPO = FORECASTING / "renewal-rt-forecast"
ENSEMBLE_REPO = FORECASTING / "co-flu-ensemble"

# The Flu MetroCast hub: the clone of the user's fork both models submit through, and
# the week's snapshot of the hub files both models read (public data, one folder per
# reference date). Override the snapshot folder with HUB_SNAPSHOTS.
HUB_FORK = FORECASTING / "flu-metrocast"
HUB_SNAPSHOTS = Path(os.environ.get("HUB_SNAPSHOTS", FORECASTING / "hub-snapshots")).expanduser()
# Held by every task that runs git in the fork (validation and submission of both
# models): `git checkout -B` there must never run twice at once.
HUB_FORK_LOCK = HUB_FORK / ".git" / "airflow-hub-fork.lock"
# Where the ODE keeps gridMET: the hub run skips the download when a recent run
# (co_weekly's, say) already refreshed it.
NW_GRIDMET = NW_REPO / "data" / "raw"

# The Airflow pool every model task of co_weekly and hub_weekly runs in (`make pool`
# creates it). A task takes one slot; one that writes files the other DAG reads (the
# ODE's gridMET, NSSP, hub files, climate, ED proxy, restricted counts) takes them all,
# so it runs alone.
POOL = "forecasting"
POOL_SLOTS = 2

# The ODE's config: [co] names the CDPHE file and its columns, and `restricted-prepare`
# writes the counts every run shares.
NW_CONFIG = RD / "neural-walk-ode-forecast" / "restricted.toml"


@dataclass(frozen=True)
class Variant:
    """One weekly CO run: its origin's lag behind the delivery and its three configs."""
    name: str
    lag_weeks: int
    nw_config: Path
    rt_config: Path
    ensemble_config: Path

    @property
    def configs(self) -> tuple[Path, Path, Path]:
        return self.nw_config, self.rt_config, self.ensemble_config


VARIANTS = (
    # The last Saturday the delivery covers.
    Variant("latest", 0,
            NW_CONFIG,
            RD / "renewal_rt" / "restricted.toml",
            RD / "co_ensemble" / "co_ensemble.toml"),
    # A week earlier: leaves out the newest week, still filling in. Its configs differ
    # only in out_dir (and the ensemble's work_dir, ode_dir, rt_dir); see the README.
    Variant("lagged", 1,
            RD / "neural-walk-ode-forecast" / "restricted_lag1.toml",
            RD / "renewal_rt" / "restricted_lag1.toml",
            RD / "co_ensemble" / "co_ensemble_lag1.toml"),
)
