"""The Flu MetroCast hub's weekly target-data update: the week's dates, the check
that the update is in, and one snapshot of the hub files for every model.

The hub (reichlab/flu-metrocast) updates its target data on Wednesdays through the
previous Saturday, the origin. Its NC, Utah and NSSP updates come in separate
commits, the NSSP one ("Weekly target-data update") usually between 08:00 and
noon Mountain Time. The check looks at the data, not the commits: the update is in
once at least half the "Flu ED visits pct" locations reach the origin. NSSP covers
most of them, so NC's or Utah's commit alone does not pass it; NYC and Utah land a
week later, so all of them never do.

Public data only. Standard library only, so Airflow needs nothing extra.
"""

from __future__ import annotations

import csv
import datetime
import io
import shutil
import urllib.request
from dataclasses import dataclass
from pathlib import Path

from forecasting.readiness import iso_week, parse_origin

REPO = "reichlab/flu-metrocast"
RAW = "https://raw.githubusercontent.com/{repo}/{ref}/{path}"
HEAD = "https://api.github.com/repos/{repo}/commits/main"
# The hub's own layout: what both models' --hub-from options read.
FILES = ("target-data/latest-data.csv", "target-data/time-series.csv",
         "auxiliary-data/locations.csv", "hub-config/tasks.json")
ED_TARGET = "Flu ED visits pct"
MIN_SHARE = 0.5
GRIDMET_VARS = ("tmmn", "tmmx", "sph")  # neural-walk-ode-forecast scripts/process_climate.py
_AGENT = {"User-Agent": "forecast-orchestration"}


# ── The week ─────────────────────────────────────────────────────────────────

def origin_for(day: datetime.date) -> datetime.date:
    """The last Saturday strictly before ``day``: the origin both models default to
    (Wednesday Dec 9 → Saturday Dec 5). A run that spills into the weekend keeps it."""
    return day - datetime.timedelta(days=(day.weekday() - 5) % 7 or 7)


def week(day: datetime.date, origin: str = "") -> dict[str, str]:
    """The run's dates: ``origin`` (ISO week, for the ODE's ORIGIN), ``origin_date`` (its
    Saturday) and ``reference_date`` (origin + 7 days, the hub round and renewal-Rt's REF).
    ``origin`` given (ISO week or Saturday) wins over the run day."""
    sat = parse_origin(origin) if origin else origin_for(day)
    return {"origin": iso_week(sat), "origin_date": sat.isoformat(),
            "reference_date": (sat + datetime.timedelta(days=7)).isoformat()}


# ── Is the update in? ────────────────────────────────────────────────────────

@dataclass(frozen=True)
class Coverage:
    """How many hub ED locations have an observation for the origin week."""
    origin: datetime.date
    current: int
    total: int
    newest: datetime.date | None

    def ready(self, min_share: float = MIN_SHARE) -> bool:
        return self.total > 0 and self.current >= min_share * self.total

    def __str__(self) -> str:
        return (f"{ED_TARGET}: {self.current}/{self.total} locations through {self.origin} "
                f"(newest week in the file: {self.newest})")


def ed_coverage(text: str, origin: datetime.date) -> Coverage:
    """``text``: the hub's target-data/latest-data.csv."""
    last: dict[str, datetime.date] = {}
    for row in csv.DictReader(io.StringIO(text)):
        if row["target"] != ED_TARGET or row["observation"] in ("", "NA"):
            continue
        d = datetime.date.fromisoformat(row["target_end_date"][:10])
        if row["location"] not in last or d > last[row["location"]]:
            last[row["location"]] = d
    return Coverage(origin, sum(d >= origin for d in last.values()), len(last),
                    max(last.values(), default=None))


def _get(url: str, headers: dict[str, str] | None = None, timeout: int = 120) -> bytes:
    req = urllib.request.Request(url, headers={**_AGENT, **(headers or {})})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read()


def raw_url(path: str, ref: str = "main") -> str:
    return RAW.format(repo=REPO, ref=ref, path=path)


def current_coverage(origin: datetime.date) -> Coverage:
    """The hub's main branch, now. (raw.githubusercontent.com caches for ~5 minutes.)"""
    return ed_coverage(_get(raw_url(FILES[0])).decode(), origin)


# ── One snapshot for every model ─────────────────────────────────────────────

def head_sha() -> str:
    return _get(HEAD.format(repo=REPO), {"Accept": "application/vnd.github.sha"},
                timeout=30).decode().strip()


def snapshot(root: Path, reference_date: str, origin: datetime.date,
             min_share: float = MIN_SHARE, sha: str | None = None) -> Path:
    """The hub files at one commit (main's head unless ``sha``), in the hub's layout, in
    ``root/<reference_date>/``, with a SNAPSHOT note of the commit. Every file comes
    from the same commit, so both models read the same data even if the hub moves on.
    Written next to the target and swapped in at the end: a failed download leaves the
    previous snapshot in place. Raises when the commit's data don't reach the origin."""
    sha = sha or head_sha()
    dest = root / reference_date
    tmp = root / f".{reference_date}.partial"
    shutil.rmtree(tmp, ignore_errors=True)
    for path in FILES:
        (tmp / path).parent.mkdir(parents=True, exist_ok=True)
        (tmp / path).write_bytes(_get(raw_url(path, sha)))
    cov = ed_coverage((tmp / FILES[0]).read_text(), origin)
    if not cov.ready(min_share):
        shutil.rmtree(tmp)
        raise RuntimeError(f"hub commit {sha[:10]}: {cov}; not the week's update")
    now = datetime.datetime.now().astimezone().isoformat(timespec="seconds")
    (tmp / "SNAPSHOT").write_text(f"repo={REPO} sha={sha} fetched={now}\n{cov}\n")
    if dest.exists():
        shutil.rmtree(dest)
    tmp.rename(dest)
    print(f"hub snapshot {sha[:10]} → {dest}\n{cov}")
    return dest


# ── Covariates ───────────────────────────────────────────────────────────────

def gridmet_fresh(raw_dir: Path, origin: datetime.date, lag_days: int = 3) -> bool:
    """True if the origin year's gridMET files were all downloaded at least ``lag_days``
    after the origin (gridMET runs a day or two behind), so they already cover the
    origin week: a co_weekly run earlier in the week has refreshed them."""
    after = datetime.datetime.combine(origin + datetime.timedelta(days=lag_days),
                                      datetime.time()).timestamp()
    files = [raw_dir / f"{var}_{origin.year}.nc" for var in GRIDMET_VARS]
    return all(f.exists() and f.stat().st_size > 0 and f.stat().st_mtime >= after
               for f in files)
