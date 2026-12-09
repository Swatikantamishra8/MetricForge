.PHONY: help setup seed elt dbt anomaly pipeline dashboard test lint clean up down

PYTHON ?= python
DBT ?= dbt
STREAMLIT ?= streamlit
PYTEST ?= pytest
SOURCE ?= local

help:
	@echo "MetricForge - Self-Hosted Data Analytics & ELT Platform"
	@echo ""
	@echo "Targets:"
	@echo "  make setup       Install Python dependencies"
	@echo "  make seed        Generate synthetic operational data (SOURCE=local|postgres)"
	@echo "  make elt         Run incremental ELT extraction into DuckDB"
	@echo "  make dbt         Run dbt models and data quality tests"
	@echo "  make anomaly     Run rolling 7-day Z-score anomaly detection"
	@echo "  make pipeline    Run full seed -> ELT -> dbt -> anomaly pipeline"
	@echo "  make dashboard   Launch Streamlit analytics dashboard"
	@echo "  make run         Run full pipeline and launch dashboard"
	@echo "  make test        Run pytest suite and dbt tests"
	@echo "  make lint        Run ruff linter"
	@echo "  make up          Start PostgreSQL + MetricForge stack via Docker Compose"
	@echo "  make down        Stop Docker Compose services"
	@echo "  make clean       Remove local DuckDB, staging files, and dbt build artifacts"

setup:
	$(PYTHON) -m pip install --upgrade pip
	$(PYTHON) -m pip install -r requirements.txt

seed:
	$(PYTHON) scripts/seed_data.py --source $(SOURCE)

elt:
	$(PYTHON) pipeline/extract_load.py --source $(SOURCE)

dbt:
	$(DBT) run --project-dir dbt_project --profiles-dir dbt_project
	$(DBT) test --project-dir dbt_project --profiles-dir dbt_project

anomaly:
	$(PYTHON) analytics/anomaly_detector.py

pipeline: seed elt dbt anomaly

dashboard:
	$(STREAMLIT) run dashboard/app.py

run: pipeline dashboard

test:
	$(PYTEST)
	$(DBT) test --project-dir dbt_project --profiles-dir dbt_project

lint:
	$(PYTHON) -m ruff check .

up:
	docker compose up --build

down:
	docker compose down

clean:
	rm -rf data/*.duckdb* data/staging/*.parquet data/staging/*.csv dbt_project/target dbt_project/logs dbt_project/dbt_packages .pytest_cache
