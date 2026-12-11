"""The CDPHE delivery's newest date and the weekly CO origins.

ORIGIN is the last Saturday of data, written as the ISO week that contains it
(co-flu-ensemble docs/CO_RESTRICTED_RUNBOOK.md): data weeks run Sunday to Saturday.
The "latest" run takes the last Saturday on or before the delivery's newest
lab_collection_date; the "lagged" run a week earlier.

The line-list is restricted: the functions here read it, but report only dates,
origins and column names, never values or counts. Standard library only, so the
Airflow environment needs nothing extra.
"""

from __future__ import annotations

import csv
import datetime
import os
import tomllib
from dataclasses import dataclass, field
from pathlib import Path

# Set in every shell Claude Code spawns (the same check as the forecasting repositories).
_LLM_SESSION_VARS = ("CLAUDECODE", "CLAUDE_CODE_SESSION_ID")


def refuse_inside_llm_session() -> None:
    hit = [v for v in _LLM_SESSION_VARS if os.environ.get(v)]
    if hit:
        raise RuntimeError("Refusing to read restricted data: this process belongs to a "
                           f"Claude Code session ({', '.join(hit)} set). Start Airflow from "
                           "your own terminal.")


# ── Weeks ────────────────────────────────────────────────────────────────────

def saturday_on_or_before(d: datetime.date) -> datetime.date:
    return d - datetime.timedelta(days=(d.weekday() - 5) % 7)


def iso_week(saturday: datetime.date) -> str:
    year, week, _ = saturday.isocalendar()
    return f"{year}-W{week:02d}"


def parse_origin(s: str) -> datetime.date:
    """An origin as an ISO week (2026-W49) or its Saturday (2026-12-05) → the Saturday."""
    s = s.strip()
    if "-W" in s.upper():
        year, week = s.upper().split("-W")
        return datetime.date.fromisocalendar(int(year), int(week), 6)
    d = datetime.date.fromisoformat(s)
    if d.weekday() != 5:
        raise ValueError(f"origin {s} is a {d:%A}; give the Saturday or the ISO week")
    return d


def origins(latest: datetime.date, variants) -> dict[str, str]:
    """{variant name: ISO week}, each variant ``lag_weeks`` before the latest Saturday."""
    return {v.name: iso_week(latest - datetime.timedelta(weeks=v.lag_weeks)) for v in variants}


# ── The line-list ────────────────────────────────────────────────────────────

@dataclass(frozen=True)
class CoSpec:
    """The [co] section of the ODE's restricted.toml: how `restricted-prepare` reads the file."""
    file: Path
    date_col: str
    county_col: str
    state_col: str | None = None
    state_values: tuple[str, ...] = ()
    filters: dict[str, tuple[str, ...]] = field(default_factory=dict)

    @property
    def columns(self) -> list[str]:
        cols = [self.county_col, self.date_col]
        return cols + ([self.state_col] if self.state_col else []) + list(self.filters)


def load_co_spec(config: Path) -> CoSpec:
    with open(config, "rb") as f:
        co = tomllib.load(f)["co"]
    return CoSpec(
        file=Path(co["file"]).expanduser(),
        date_col=co["date_col"],
        county_col=co["county_col"],
        state_col=co.get("state_col"),
        state_values=tuple(co.get("state_values", ())),
        filters={k: tuple(v) for k, v in co.get("filters", {}).items()},
    )


def parse_date(s: str) -> datetime.date | None:
    """ISO dates (time part ignored) and US month/day/year; None if neither."""
    s = s.strip()
    if not s:
        return None
    try:
        return datetime.date.fromisoformat(s[:10])
    except ValueError:
        pass
    for fmt in ("%m/%d/%Y", "%m/%d/%y"):
        try:
            return datetime.datetime.strptime(s.split()[0], fmt).date()
        except ValueError:
            pass
    return None


class DeliveryError(Exception):
    """The delivery can't be used. Messages name columns and dates only."""


def missing_columns(path: Path, spec: CoSpec) -> list[str]:
    with open(path, newline="", encoding="utf-8-sig") as f:
        header = next(csv.reader(f), [])
    return [c for c in spec.columns if c not in header]


def newest_date(path: Path, spec: CoSpec, today: datetime.date | None = None) -> datetime.date:
    """The newest date_col among the rows `restricted-prepare` keeps (state and row
    filters as in neural-walk-ode-forecast's restricted.py). Dates after ``today`` are
    typos and are ignored."""
    if path.suffix.lower() != ".csv":  # any case: ingest accepts Export.CSV
        raise DeliveryError(f"{path.name}: only .csv deliveries are supported")
    missing = missing_columns(path, spec)
    if missing:
        raise DeliveryError(f"{path.name}: missing columns {missing}")
    today = today or datetime.date.today()
    allowed = {k: {v.strip().casefold() for v in vals} for k, vals in spec.filters.items()}
    newest, n_future = None, 0
    with open(path, newline="", encoding="utf-8-sig") as f:
        for row in csv.DictReader(f):
            if spec.state_col and row[spec.state_col].strip() not in spec.state_values:
                continue
            if any(row[k].strip().casefold() not in vals for k, vals in allowed.items()):
                continue
            d = parse_date(row[spec.date_col])
            if d is None:
                continue
            if d > today:
                n_future += 1
                continue
            if newest is None or d > newest:
                newest = d
    if newest is None:
        raise DeliveryError(f"{path.name}: no row with a readable {spec.date_col} "
                            "after the state and row filters")
    if n_future:
        print(f"warning: {path.name}: rows dated after {today} were ignored")
    return newest


def resolve_origins(config: Path, variants, origin: str = "",
                    today: datetime.date | None = None) -> dict[str, str]:
    """The origin of each run: from ``origin`` (the latest run's, as given when
    triggering by hand) or else from the delivery's newest date."""
    if origin:
        latest = parse_origin(origin)
        print(f"latest origin {iso_week(latest)} (given)")
    else:
        refuse_inside_llm_session()
        spec = load_co_spec(config)
        newest = newest_date(spec.file, spec, today)
        latest = saturday_on_or_before(newest)
        print(f"delivery through {newest}: latest origin {iso_week(latest)} (Saturday {latest})")
    out = origins(latest, variants)
    print("origins: " + ", ".join(f"{k} {v}" for k, v in out.items()))
    return out
