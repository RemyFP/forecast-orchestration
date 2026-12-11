import datetime

import pytest
from conftest import write_line_list

from forecasting import readiness, settings
from forecasting.readiness import DeliveryError

D = datetime.date
MONDAY = D(2026, 12, 7)


@pytest.mark.parametrize("day, saturday", [
    (D(2026, 12, 7), D(2026, 12, 5)),   # Monday → 2 days before
    (D(2026, 12, 5), D(2026, 12, 5)),   # a Saturday is its own week's end
    (D(2026, 12, 4), D(2026, 11, 28)),  # Friday → the week before
    (D(2026, 12, 6), D(2026, 12, 5)),   # Sunday
])
def test_saturday_on_or_before(day, saturday):
    assert readiness.saturday_on_or_before(day) == saturday


def test_iso_week_matches_the_runbook():
    # CO_RESTRICTED_RUNBOOK: 2026-W42 = Saturday 2026-10-17.
    assert readiness.iso_week(D(2026, 10, 17)) == "2026-W42"
    assert readiness.parse_origin("2026-W42") == D(2026, 10, 17)
    assert readiness.parse_origin("2026-10-17") == D(2026, 10, 17)


def test_iso_week_across_the_new_year():
    sat = D(2027, 1, 2)
    assert readiness.iso_week(sat) == "2026-W53"
    assert readiness.parse_origin("2026-W53") == sat


def test_parse_origin_rejects_a_weekday():
    with pytest.raises(ValueError, match="Monday"):
        readiness.parse_origin("2026-12-07")


def test_origins_of_the_two_runs():
    assert readiness.origins(D(2026, 12, 5), settings.VARIANTS) == {
        "latest": "2026-W49", "lagged": "2026-W48"}


@pytest.mark.parametrize("s, d", [
    ("2026-12-07", D(2026, 12, 7)),
    ("2026-12-07 13:45:00", D(2026, 12, 7)),
    ("2026-12-07T13:45:00", D(2026, 12, 7)),
    ("12/07/2026", D(2026, 12, 7)),
    ("12/7/26", D(2026, 12, 7)),
    ("", None),
    ("unknown", None),
])
def test_parse_date(s, d):
    assert readiness.parse_date(s) == d


def test_newest_date_applies_the_prepare_filters(config, raw_dir):
    spec = readiness.load_co_spec(config)
    write_line_list(spec.file, [
        ("CO", "2026-12-01", "POSITIVE"),
        ("Colorado", "2026-12-07", " positive "),  # case and spaces ignored, as in prepare
        ("NM", "2026-12-08", "POSITIVE"),          # another state
        ("CO", "2026-12-08", "NEGATIVE"),          # filtered out
        ("CO", "", "POSITIVE"),                    # no date
        ("CO", "2062-12-07", "POSITIVE"),          # a typo in the future
    ])
    assert readiness.newest_date(spec.file, spec, today=MONDAY) == D(2026, 12, 7)


def test_newest_date_needs_the_columns(config):
    spec = readiness.load_co_spec(config)
    spec.file.parent.mkdir(parents=True)
    spec.file.write_text('"","patient_record_number","lab_collection_date"\n"1","P1","2026-12-07"\n')
    with pytest.raises(DeliveryError, match="address_at_diagnosis_county"):
        readiness.newest_date(spec.file, spec, today=MONDAY)


def test_newest_date_needs_a_usable_row(config):
    spec = readiness.load_co_spec(config)
    write_line_list(spec.file, [("NM", "2026-12-07", "POSITIVE")])
    with pytest.raises(DeliveryError, match="no row"):
        readiness.newest_date(spec.file, spec, today=MONDAY)


def test_resolve_origins_from_a_monday_delivery(config):
    spec = readiness.load_co_spec(config)
    write_line_list(spec.file, [("CO", "2026-12-07", "POSITIVE")])
    assert readiness.resolve_origins(config, settings.VARIANTS, today=MONDAY) == {
        "latest": "2026-W49", "lagged": "2026-W48"}


def test_resolve_origins_given_by_hand_reads_nothing(tmp_path):
    out = readiness.resolve_origins(tmp_path / "absent.toml", settings.VARIANTS, origin="2026-W45")
    assert out == {"latest": "2026-W45", "lagged": "2026-W44"}


def test_refuses_inside_a_claude_code_session(config, monkeypatch):
    monkeypatch.setenv("CLAUDECODE", "1")
    with pytest.raises(RuntimeError, match="Claude Code"):
        readiness.resolve_origins(config, settings.VARIANTS)
