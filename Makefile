# The tests run in Airflow's own environment (plus pytest), the one the DAGs run in.
#   make test        readiness, ingest and DAG-structure tests (synthetic data only)
#   make status      is Airflow running: the launchd agent and each component's health
AIRFLOW_PY ?= $(HOME)/Work/airflow/.venv/bin/python

.PHONY: test status

test:
	uv run --no-project --python $(AIRFLOW_PY) --with pytest pytest -q

AIRFLOW_URL ?= http://localhost:8080

status:
	@launchctl print gui/$$(id -u)/local.airflow 2>/dev/null | grep -E "^\s*(state|pid) =" \
		|| echo "launchd agent local.airflow: not loaded"
	@curl -sf -m 5 $(AIRFLOW_URL)/api/v2/monitor/health | python3 -c 'import json, sys; \
		[print(k + ": " + v["status"]) for k, v in json.load(sys.stdin).items()]' \
		|| echo "Airflow API: not responding at $(AIRFLOW_URL)"
