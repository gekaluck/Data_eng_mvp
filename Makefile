# =============================================================================
# Data Engineering MVP — Convenience Commands
# =============================================================================
# Usage: make <target>
# Run `make help` to see all available targets.
# =============================================================================

.PHONY: build up down restart ps logs logs-scheduler trino logs-trino lab logs-lab superset superset-init logs-superset test test-schemas test-dag clean help

# Opt-in services (D067). Named on every stop and log target: a bare `compose down` or
# `compose logs` skips a running profiled service (I44).
OPT_IN_PROFILES = --profile serving --profile tools

## Build the custom Airflow image (required once after Dockerfile changes, M3+)
build:
	docker compose build

## Start the core services in detached mode (Jupyter and Superset are opt-in, D067)
up:
	docker compose up -d

## Stop all services
down:
	docker compose $(OPT_IN_PROFILES) down

## Rebuild image and restart all services
restart:
	docker compose $(OPT_IN_PROFILES) down && docker compose build && docker compose up -d

## Show running containers
ps:
	docker compose $(OPT_IN_PROFILES) ps

## Tail logs for all services
logs:
	docker compose $(OPT_IN_PROFILES) logs -f

## Tail scheduler logs (useful for DAG import errors)
logs-scheduler:
	docker compose logs -f airflow-scheduler

## Start the Trino query engine
trino:
	docker compose up -d trino

## Tail Trino logs
logs-trino:
	docker compose logs -f trino

## Tail JupyterLab logs
logs-lab:
	docker compose --profile tools logs -f jupyter-lab

## Open the local notebook browser service
lab:
	docker compose --profile tools up -d jupyter-lab

## Build, initialize, and open the optional Superset serving profile
superset:
	docker compose --profile serving up -d --build superset

## Re-run the idempotent Superset metadata and dashboard bootstrap
superset-init:
	docker compose --profile serving run --rm superset-init

## Tail Superset web and initialization logs
logs-superset:
	docker compose --profile serving logs -f superset superset-init

## Run all tests inside the scheduler container
test:
	docker compose exec airflow-scheduler python -m pytest /opt/airflow/tests/ -v

## Run only schema tests (fast, no Airflow dependency)
test-schemas:
	docker compose exec airflow-scheduler python -m pytest /opt/airflow/tests/test_schemas.py -v

## Run only DAG integrity tests
test-dag:
	docker compose exec airflow-scheduler python -m pytest /opt/airflow/tests/test_dag_integrity.py -v

## Stop services and remove volumes (WARNING: deletes all data)
clean:
	docker compose $(OPT_IN_PROFILES) down -v

## Show this help message
help:
	@echo Available targets:
	@echo   build           - Build the custom Airflow image (run after Dockerfile changes)
	@echo   up              - Start the core services (not Jupyter or Superset)
	@echo   down            - Stop all services
	@echo   restart         - Rebuild image and restart all services
	@echo   ps              - Show running containers
	@echo   logs            - Tail all logs
	@echo   logs-scheduler  - Tail scheduler logs
	@echo   trino           - Start the Trino query engine
	@echo   logs-trino      - Tail Trino logs
	@echo   logs-lab        - Tail JupyterLab logs
	@echo   lab             - Start the opt-in JupyterLab browser service
	@echo   superset        - Build and start the Superset serving profile
	@echo   superset-init   - Re-run the idempotent Superset asset bootstrap
	@echo   logs-superset   - Tail Superset web and initialization logs
	@echo   test            - Run all tests inside Docker
	@echo   test-schemas    - Run schema tests only
	@echo   test-dag        - Run DAG integrity tests only
	@echo   clean           - Stop services and delete volumes
