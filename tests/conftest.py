"""Synthetic data only. Every path points into a temporary folder, set before the DAG
modules are imported (settings reads the environment once)."""

from __future__ import annotations

import os
import tempfile
from pathlib import Path

import pytest

_TMP = Path(tempfile.mkdtemp(prefix="forecast-orchestration-tests-"))
os.environ["FORECASTING_ROOT"] = str(_TMP / "Forecasting")
os.environ["RESTRICTED_DATA"] = str(_TMP / "RestrictedData")
os.environ["AIRFLOW_HOME"] = str(_TMP / "airflow")
os.environ["AIRFLOW__CORE__LOAD_EXAMPLES"] = "False"
os.environ["AIRFLOW__CORE__UNIT_TEST_MODE"] = "True"

HEADER = ["", "patient_record_number", "address_at_diagnosis_state",
          "address_at_diagnosis_county", "lab_collection_date", "test_result"]


def write_line_list(path: Path, rows: list[tuple[str, str, str]]) -> Path:
    """rows: (state, date, test_result); the county and record number are made up."""
    path.parent.mkdir(parents=True, exist_ok=True)
    lines = [",".join(f'"{h}"' for h in HEADER)]
    lines += [f'"{i}","P{i:05d}","{state}","Denver","{date}","{result}"'
              for i, (state, date, result) in enumerate(rows, 1)]
    path.write_text("\n".join(lines) + "\n")
    return path


@pytest.fixture(autouse=True)
def _outside_llm_session(monkeypatch):
    """The readers refuse to run in a Claude Code shell; the tests read synthetic files."""
    for var in ("CLAUDECODE", "CLAUDE_CODE_SESSION_ID"):
        monkeypatch.delenv(var, raising=False)


@pytest.fixture
def raw_dir(tmp_path) -> Path:
    return tmp_path / "raw"


@pytest.fixture
def config(tmp_path, raw_dir) -> Path:
    """A restricted.toml with the [co] section of neural-walk-ode-forecast's template."""
    cfg = tmp_path / "restricted.toml"
    cfg.write_text(f'''
[co]
enabled = true
file = "{raw_dir / 'co_flu_hosp.csv'}"
county_col = "address_at_diagnosis_county"
date_col = "lab_collection_date"
state_col = "address_at_diagnosis_state"
state_values = ["CO", "Colorado"]
filters = {{ test_result = ["POSITIVE"] }}
''')
    return cfg
