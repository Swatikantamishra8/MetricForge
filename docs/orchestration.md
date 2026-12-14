# Orchestrating MetricForge with Airflow & Prefect

MetricForge ships ready-to-use orchestration templates in `orchestration/` so you can schedule the end-to-end pipeline (`extract_load` → `dbt run` → `dbt test` → `anomaly_detector` → `alerts`) in production.

## 1. Install Orchestration Dependencies

```bash
pip install ".[orchestration]"
```

## 2. Apache Airflow (`orchestration/airflow_dag.py`)

Copy or symlink `orchestration/airflow_dag.py` into your Airflow `dags/` folder (with `AIRFLOW__CORE__DAGS_FOLDER` or repo mounted as working directory):

```bash
export AIRFLOW_HOME=~/airflow
cp orchestration/airflow_dag.py "$AIRFLOW_HOME/dags/metricforge_dag.py"
airflow dags test metricforge_daily_elt 2026-01-01
```

## 3. Prefect (`orchestration/prefect_flow.py`)

Run the Prefect flow directly or deploy a daily schedule:

```bash
python orchestration/prefect_flow.py
prefect deploy orchestration/prefect_flow.py:metricforge_flow -n daily-elt --cron "0 2 * * *"
```
