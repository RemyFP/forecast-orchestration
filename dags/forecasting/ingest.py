"""Move a new CDPHE delivery from the inbox into place, keeping the previous one.

    raw/inbox/<any name>.csv   ← drop the download here
    raw/co_flu_hosp.csv        ← the file `restricted-prepare` reads ([co] file)
    raw/archive/co_flu_hosp_through_<newest date>.csv   ← each replaced delivery

The new file is checked before anything moves: one CSV in the inbox, with the
columns of [co], not older than the file it replaces.
"""

from __future__ import annotations

import datetime
import os
from pathlib import Path

from forecasting.readiness import CoSpec, DeliveryError, newest_date, refuse_inside_llm_session


def inbox_dir(spec: CoSpec) -> Path:
    return spec.file.parent / "inbox"


def archive_dir(spec: CoSpec) -> Path:
    return spec.file.parent / "archive"


def inbox_files(spec: CoSpec) -> list[Path]:
    """The inbox's CSV files, any name or case of .csv; hidden files (macOS ._* copies) aside."""
    d = inbox_dir(spec)
    if not d.is_dir():
        return []
    return sorted(p for p in d.iterdir()
                  if p.is_file() and p.suffix.lower() == ".csv" and not p.name.startswith("."))


def check_delivery(spec: CoSpec, today: datetime.date | None = None) -> Path:
    """The inbox's one delivery, once checked; raises DeliveryError otherwise."""
    refuse_inside_llm_session()
    files = inbox_files(spec)
    if len(files) != 1:
        raise DeliveryError(f"{inbox_dir(spec)} holds {len(files)} CSV files; expected one")
    new = files[0]
    new_through = newest_date(new, spec, today)
    if spec.file.exists():
        live_through = newest_date(spec.file, spec, today)
        if new_through < live_through:
            raise DeliveryError(f"{new.name} runs through {new_through}, older than the "
                                f"current {spec.file.name} (through {live_through})")
        if new_through == live_through:
            print(f"warning: {new.name} ends on the same date as the current file "
                  f"({new_through}); replacing it anyway (a corrected delivery?)")
    print(f"{new.name}: delivery through {new_through}")
    return new


def archive_and_replace(spec: CoSpec, new: Path, today: datetime.date | None = None) -> Path:
    """Archive the current file (named by its newest date), then move ``new`` into place.
    Returns the archived path, or the live path when there was nothing to archive."""
    refuse_inside_llm_session()
    archived = spec.file
    if spec.file.exists():
        through = newest_date(spec.file, spec, today)
        archive_dir(spec).mkdir(exist_ok=True)
        archived = archive_dir(spec) / f"{spec.file.stem}_through_{through}{spec.file.suffix}"
        n = 1
        while archived.exists():
            n += 1
            archived = archive_dir(spec) / f"{spec.file.stem}_through_{through}_{n}{spec.file.suffix}"
        os.replace(spec.file, archived)
        print(f"archived the previous delivery → {archived}")
    os.replace(new, spec.file)
    print(f"{new.name} → {spec.file}")
    return archived
