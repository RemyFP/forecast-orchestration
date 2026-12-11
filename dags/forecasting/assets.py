"""Assets shared between DAGs: one DAG's task updates it, which starts the DAGs scheduled on it."""

from airflow.sdk import Asset

from forecasting import settings

# The CDPHE line-list `restricted-prepare` reads. co_ingest updates it; co_weekly runs on it.
CO_DELIVERY = Asset(name="co_delivery",
                    uri=f"file://{settings.RD}/neural-walk-ode-forecast/raw/co_flu_hosp.csv")
