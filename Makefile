# The tests run in Airflow's own environment (plus pytest), the one the DAGs run in.
#   make test        readiness, ingest and DAG-structure tests (synthetic data only)
#   make status      is Airflow running: the launchd agent and each component's health
#   make pool        create (or resize) the pool co_weekly and hub_weekly share; once
#                    (from any folder: make -C ~/Work/Forecasting/forecast-orchestration pool)
AIRFLOW_PY ?= $(HOME)/Work/airflow/.venv/bin/python

.PHONY: test status pool

test:
	uv run --no-project --python $(AIRFLOW_PY) --with pytest pytest -q

AIRFLOW_URL ?= http://localhost:8080

status:
	@launchctl print gui/$$(id -u)/local.airflow 2>/dev/null | grep -E "^\s*(state|pid) =" \
		|| echo "launchd agent local.airflow: not loaded"
	@curl -sf -m 5 $(AIRFLOW_URL)/api/v2/monitor/health | python3 -c 'import json, sys; \
		[print(k + ": " + v["status"]) for k, v in json.load(sys.stdin).items()]' \
		|| echo "Airflow API: not responding at $(AIRFLOW_URL)"

# The pool co_weekly and hub_weekly share, in the database of the Airflow that
# start_airflow.sh runs (its AIRFLOW_HOME; a plain shell's `airflow` would use ~/airflow).
# Without it the DAGs' model tasks are never scheduled ("non-existent pool" warning).
AIRFLOW_HOME_DIR ?= $(HOME)/Work/airflow

pool:
	AIRFLOW_HOME=$(AIRFLOW_HOME_DIR) $(dir $(AIRFLOW_PY))airflow pools set forecasting 2 \
		"co_weekly and hub_weekly model tasks; ODE shared-file writers take both slots"
	AIRFLOW_HOME=$(AIRFLOW_HOME_DIR) $(dir $(AIRFLOW_PY))airflow pools list
