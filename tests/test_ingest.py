import datetime

import pytest
from conftest import write_line_list

from forecasting import ingest, readiness
from forecasting.readiness import DeliveryError

MONDAY = datetime.date(2026, 12, 7)


@pytest.fixture
def spec(config):
    return readiness.load_co_spec(config)


def drop(spec, name, through):
    return write_line_list(ingest.inbox_dir(spec) / name, [("CO", through, "POSITIVE")])


def test_empty_or_missing_inbox(spec):
    assert ingest.inbox_files(spec) == []
    ingest.inbox_dir(spec).mkdir(parents=True)
    (ingest.inbox_dir(spec) / "notes.txt").write_text("not a delivery")
    assert ingest.inbox_files(spec) == []


def test_new_delivery_replaces_and_archives_the_current_one(spec):
    write_line_list(spec.file, [("CO", "2026-11-30", "POSITIVE")])
    new = drop(spec, "Flu Hosp Export (3).csv", "2026-12-07")

    assert ingest.check_delivery(spec, today=MONDAY) == new
    archived = ingest.archive_and_replace(spec, new, today=MONDAY)

    assert archived == ingest.archive_dir(spec) / "co_flu_hosp_through_2026-11-30.csv"
    assert archived.exists()
    assert readiness.newest_date(spec.file, spec, today=MONDAY) == MONDAY
    assert ingest.inbox_files(spec) == []


def test_first_delivery_has_nothing_to_archive(spec):
    new = drop(spec, "export.csv", "2026-12-07")
    assert ingest.archive_and_replace(spec, ingest.check_delivery(spec, today=MONDAY),
                                      today=MONDAY) == spec.file
    assert spec.file.exists() and not ingest.archive_dir(spec).exists()
    assert not new.exists()


def test_same_end_date_is_archived_under_a_new_name(spec):
    for _ in range(2):
        write_line_list(spec.file, [("CO", "2026-11-30", "POSITIVE")])
        new = drop(spec, "export.csv", "2026-11-30")
        ingest.archive_and_replace(spec, ingest.check_delivery(spec, today=MONDAY), today=MONDAY)
    names = sorted(p.name for p in ingest.archive_dir(spec).iterdir())
    assert names == ["co_flu_hosp_through_2026-11-30.csv", "co_flu_hosp_through_2026-11-30_2.csv"]
    assert not new.exists()


def test_rejects_an_older_delivery_and_moves_nothing(spec):
    write_line_list(spec.file, [("CO", "2026-12-07", "POSITIVE")])
    new = drop(spec, "old.csv", "2026-11-30")
    with pytest.raises(DeliveryError, match="older"):
        ingest.check_delivery(spec, today=MONDAY)
    assert new.exists() and readiness.newest_date(spec.file, spec, today=MONDAY) == MONDAY


def test_rejects_two_files_in_the_inbox(spec):
    drop(spec, "a.csv", "2026-12-07")
    drop(spec, "b.csv", "2026-12-07")
    with pytest.raises(DeliveryError, match="2 CSV files"):
        ingest.check_delivery(spec, today=MONDAY)


def test_rejects_missing_columns(spec):
    d = ingest.inbox_dir(spec)
    d.mkdir(parents=True)
    (d / "export.csv").write_text('"","lab_collection_date"\n"1","2026-12-07"\n')
    with pytest.raises(DeliveryError, match="missing columns"):
        ingest.check_delivery(spec, today=MONDAY)


def test_inbox_takes_any_name_and_case_but_not_hidden_files(spec):
    new = drop(spec, "Flu Export 2026-12-07.CSV", "2026-12-07")
    (ingest.inbox_dir(spec) / "._Flu Export 2026-12-07.CSV").write_text("macOS metadata")
    (ingest.inbox_dir(spec) / "export.xlsx").write_text("not a CSV")
    assert ingest.inbox_files(spec) == [new]
    assert ingest.check_delivery(spec, today=MONDAY) == new
