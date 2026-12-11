"""The hub run's week, readiness check, snapshot and gridMET freshness. No network: the
downloads are replaced by synthetic files."""

from __future__ import annotations

import datetime
import os

import pytest

from forecasting import hub

D = datetime.date
ORIGIN = D(2026, 12, 5)
HEADER = '"target_end_date","location","target","observation"\n'


def latest_data(rows: list[tuple[str, str, str, str]]) -> str:
    return HEADER + "".join(f'{d},"{loc}","{t}",{obs}\n' for d, loc, t, obs in rows)


def ed_rows(n_current: int, n_behind: int) -> list[tuple[str, str, str, str]]:
    rows = [("2026-11-28", f"loc{i}", hub.ED_TARGET, "0.5") for i in range(n_current + n_behind)]
    rows += [("2026-12-05", f"loc{i}", hub.ED_TARGET, "0.6") for i in range(n_current)]
    return rows


@pytest.mark.parametrize("day, origin", [
    (D(2026, 12, 9), D(2026, 12, 5)),    # Wednesday
    (D(2026, 12, 12), D(2026, 12, 5)),   # Saturday: the one before, not that day
    (D(2026, 12, 13), D(2026, 12, 12)),  # Sunday
])
def test_origin_is_the_last_saturday_before_the_day(day, origin):
    assert hub.origin_for(day) == origin


def test_week_dates_and_override():
    assert hub.week(D(2026, 12, 9)) == {"origin": "2026-W49", "origin_date": "2026-12-05",
                                       "reference_date": "2026-12-12"}
    assert hub.week(D(2026, 12, 9), "2026-W45")["reference_date"] == "2026-11-14"
    assert hub.week(D(2026, 12, 9), "2026-11-07")["origin"] == "2026-W45"


def test_coverage_counts_locations_through_the_origin():
    rows = ed_rows(95, 8) + [("2026-11-28", "bay-area", "Flu hosp admits", "40"),
                             ("2026-12-05", "loc200", hub.ED_TARGET, "NA")]
    cov = hub.ed_coverage(latest_data(rows), ORIGIN)
    assert (cov.current, cov.total, cov.newest) == (95, 103, ORIGIN)
    assert cov.ready()


def test_nc_or_utah_alone_is_not_the_update():
    """Their commits come first on Wednesdays: a few locations reach the origin."""
    cov = hub.ed_coverage(latest_data(ed_rows(3, 100)), ORIGIN)
    assert not cov.ready()
    assert not hub.ed_coverage(HEADER, ORIGIN).ready()


@pytest.fixture
def fake_hub(monkeypatch):
    """The hub at commit abc123: each file's content names its path; latest-data.csv
    reaches the origin for ``state['current']`` of 10 locations."""
    state = {"current": 10, "urls": []}

    def get(url, headers=None, timeout=120):
        state["urls"].append(url)
        if url.endswith(hub.FILES[0]):
            return latest_data(ed_rows(state["current"], 10 - state["current"])).encode()
        return url.encode()

    monkeypatch.setattr(hub, "_get", get)
    monkeypatch.setattr(hub, "head_sha", lambda: "abc123")
    return state


def test_snapshot_pins_one_commit(tmp_path, fake_hub):
    dest = hub.snapshot(tmp_path, "2026-12-12", ORIGIN)
    assert dest == tmp_path / "2026-12-12"
    assert all(u.startswith("https://raw.githubusercontent.com/reichlab/flu-metrocast/abc123/")
               for u in fake_hub["urls"])
    for path in hub.FILES[1:]:
        assert (dest / path).read_text().endswith(path)
    assert "sha=abc123" in (dest / "SNAPSHOT").read_text()
    assert not list(tmp_path.glob(".*partial"))


def test_snapshot_refuses_a_hub_before_the_update(tmp_path, fake_hub):
    hub.snapshot(tmp_path, "2026-12-12", ORIGIN)
    fake_hub["current"] = 2
    with pytest.raises(RuntimeError, match="not the week's update"):
        hub.snapshot(tmp_path, "2026-12-12", ORIGIN)
    # The previous snapshot stays.
    assert "sha=abc123" in (tmp_path / "2026-12-12" / "SNAPSHOT").read_text()
    assert not list(tmp_path.glob(".*partial"))
    # wait_for_hub off: min_share 0 takes the hub as it is.
    hub.snapshot(tmp_path, "2026-12-12", ORIGIN, min_share=0.0)


def _touch(path, day: datetime.date):
    path.write_bytes(b"x")
    t = datetime.datetime.combine(day, datetime.time(12)).timestamp()
    os.utime(path, (t, t))


def test_gridmet_fresh_after_the_origin_week(tmp_path):
    for var in hub.GRIDMET_VARS:
        _touch(tmp_path / f"{var}_2026.nc", D(2026, 12, 8))    # Tuesday after the origin
    assert hub.gridmet_fresh(tmp_path, ORIGIN)
    _touch(tmp_path / "sph_2026.nc", D(2026, 12, 6))           # Sunday: may miss Saturday
    assert not hub.gridmet_fresh(tmp_path, ORIGIN)
    (tmp_path / "sph_2026.nc").unlink()
    assert not hub.gridmet_fresh(tmp_path, ORIGIN)
