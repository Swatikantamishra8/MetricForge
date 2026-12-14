# MetricForge

[![CI](https://img.shields.io/badge/CI-pytest%20%2B%20dbt%20test-2ea44f)](.github/workflows/ci.yml)
[![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue.svg)](https://www.python.org/downloads/)
[![DuckDB](https://img.shields.io/badge/OLAP-DuckDB-FFF000?logo=duckdb&logoColor=black)](https://duckdb.org/)
[![dbt](https://img.shields.io/badge/Transform-dbt--duckdb-FF694B?logo=dbt&logoColor=white)](https://www.getdbt.com/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

**MetricForge** is a self-hosted, open-source Data Analytics and ELT platform that transforms raw operational databases (ERP, orders, inventory movements, and system activity) into executive KPI dashboards and automated anomaly alerts — **without heavy cloud warehouse or BI licensing costs**.

---

## Why MetricForge?

Small-to-mid-sized engineering and operations teams often face an all-or-nothing dilemma:
- **Ad-hoc SQL scripts & spreadsheets** break silently, lack lineage/tests, and miss operational spikes until customers complain.
- **Enterprise cloud stacks** (Snowflake + Fivetran + Looker/Tableau) cost thousands of dollars per month before delivering a single chart.

MetricForge gives you a **single-node, reproducible modern data stack** powered by **DuckDB**, **dbt-core**, **PostgreSQL**, and **Streamlit** that runs locally in seconds or deploys via `docker compose up`.

---

## Architecture

```mermaid
flowchart LR
    subgraph Sources["Operational Sources"]
        PG["PostgreSQL / MySQL"]
        API["REST APIs (Paginated)"]
        STG["Local Staging (Parquet / CSV)"]
    end

    subgraph ELT["Incremental ELT (Python)"]
        EX["pipeline/extract_load.py\nConnectors + Schema Validation + Dry-Run"]
    end

    subgraph Warehouse["DuckDB Analytical Store (data/metricforge.duckdb)"]
        RAW["raw schema\norders, inventory_movements, system_activity"]
        DBT_STG["staging schema (dbt)\nstg_orders, stg_inventory_movements, stg_system_activity"]
        MARTS["marts schema (dbt Star Schema)\ndim_entities, fct_daily_metrics"]
        ANOM["marts.mart_anomalies\nZ-Score / MAD / EWMA + Seasonal"]
    end

    subgraph Serving["Serving, Reports & Alerting"]
        UI["Streamlit Dashboard\nKPIs, Themes, Presets, CSV & PDF Export"]
        AL["analytics/alerts.py\nSlack & Telegram Webhooks"]
    end

    PG --> EX
    API --> EX
    STG --> EX
    EX --> RAW
    RAW --> DBT_STG
    DBT_STG --> MARTS
    MARTS --> ANOM
    MARTS --> UI
    ANOM --> UI
    ANOM --> AL
```

---

## Quickstart

### Option A: One-Command Local Run (No Docker Required)

```bash
# 1. Create and activate a virtual environment
python -m venv .venv
source .venv/bin/activate        # Windows PowerShell: .venv\Scripts\Activate.ps1

# 2. Install dependencies & run the full pipeline + dashboard
make setup
make run
```

Or run each stage explicitly:

```bash
python scripts/seed_data.py --source local
python pipeline/extract_load.py --source local
dbt run --project-dir dbt_project --profiles-dir dbt_project
dbt test --project-dir dbt_project --profiles-dir dbt_project
python analytics/anomaly_detector.py
streamlit run dashboard/app.py
```

### Option B: Docker Compose (PostgreSQL + MetricForge)

```bash
cp .env.example .env
make up
```

Then open **http://localhost:8501** in your browser.

---

## Running Tests & Quality Checks

```bash
# Run pytest unit/integration tests + dbt schema & data quality tests
make test

# Or directly:
pytest
dbt test --project-dir dbt_project --profiles-dir dbt_project
ruff check .
```

---

## Dashboard Preview

When you launch `streamlit run dashboard/app.py`, MetricForge serves an interactive executive workspace featuring:

- **Executive KPI Cards**: Total Revenue, Order Volume, Average Order Value, Net Inventory Delta, System Error Rate, and Active Anomaly Count with period-over-period deltas.
- **Interactive Time-Series Charts**: Daily revenue, order volume, inventory turnover, and system latency/error trends overlaid with **7-day rolling baselines** and **flagged anomaly markers** (spikes & drops).
- **Entity Breakdown (`dim_entities`)**: Filter metrics across regions, product categories, warehouses, or services.
- **Anomaly Triage Table, PDF & CSV Export**: Inspect Z-scores/MAD/EWMA scores, expected baselines, severity (`warning` / `critical`), download filtered metrics or anomaly logs as CSV, or export a multi-section **Executive PDF Report** (`analytics/report_generator.py`).

### Additional Capabilities

- **Connectors (`pipeline/connectors/`)**: `local`, `postgres`, `mysql` (via PyMySQL), and `rest_api` (cursor/offset pagination with `429`/`5xx` exponential backoff).
- **Dry-Run & JSON Observability**: `python pipeline/extract_load.py --dry-run --json-summary`.
- **Slack & Telegram Alerts**: `python analytics/alerts.py --channel slack|telegram`.
- **Multi-Tenant Workspaces & Backups**: Pass `--tenant <org_id>` across CLI/dashboard and snapshot via `python pipeline/backup.py backup`.
- **Orchestration**: See [docs/orchestration.md](docs/orchestration.md) for Apache Airflow and Prefect templates.

> *Screenshot / GIF placeholder:* Add a screenshot at `docs/assets/dashboard_preview.png` after launching locally (`![MetricForge Dashboard](docs/assets/dashboard_preview.png)`).

---

## Project Structure

```text
├── analytics/               # Rolling statistics & Z-score anomaly detection
├── dashboard/               # Streamlit interactive analytics UI
├── data/                    # DuckDB warehouse & local Parquet/CSV staging
├── dbt_project/             # dbt-duckdb staging models, Star Schema marts & tests
├── pipeline/                # Incremental ELT extractor with schema validation
├── scripts/                 # Synthetic operational dataset & anomaly seeder
├── tests/                   # pytest suite for ELT & anomaly detection
├── docker-compose.yml       # PostgreSQL source DB + MetricForge app container
├── Makefile                 # Developer workflow automation
├── SPEC.md                  # Technical specification & Star Schema design
└── ROADMAP.md               # Tiered open-source contributor roadmap
```

---

## Contributing & Open-Source Programs

MetricForge welcomes contributors from **KWoC**, **GSSoC**, **GSoC**, and the wider open-source data engineering community!
- Read [CONTRIBUTING.md](CONTRIBUTING.md) for setup instructions and PR standards.
- Browse [ROADMAP.md](ROADMAP.md) for 10 starter-to-advanced issues ready to claim.
- Review [SPEC.md](SPEC.md) for the Star Schema and anomaly detection math.

Licensed under the [MIT License](LICENSE).
