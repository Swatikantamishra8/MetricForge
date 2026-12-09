# Contributing to MetricForge

Thank you for your interest in contributing to **MetricForge**! Whether you're participating in **KWoC**, **GSSoC**, **GSoC**, or exploring open-source data engineering, we welcome pull requests of all sizes.

## Getting Started

1. **Fork & Clone**
   ```bash
   git clone https://github.com/<your-username>/metricforge.git
   cd metricforge
   ```
2. **Create a Virtual Environment & Install Dependencies**
   ```bash
   python -m venv .venv
   source .venv/bin/activate   # Windows: .venv\Scripts\Activate.ps1
   pip install -r requirements.txt
   ```
3. **Run the Pipeline Locally**
   ```bash
   python scripts/seed_data.py --source local
   python pipeline/extract_load.py --source local
   dbt run --project-dir dbt_project --profiles-dir dbt_project
   dbt test --project-dir dbt_project --profiles-dir dbt_project
   python analytics/anomaly_detector.py
   ```
4. **Verify Tests & Linting**
   ```bash
   ruff check .
   pytest
   ```

## Branch & Commit Conventions

- Create a focused branch from `main`:
  - `feat/<short-description>`
  - `fix/<short-description>`
  - `docs/<short-description>`
- Write clear, imperative commit messages (e.g., `feat(elt): add MySQL incremental connector`).

## Pull Request Process

1. Check [ROADMAP.md](ROADMAP.md) or existing GitHub Issues before starting large changes.
2. Include unit tests in `tests/` for Python modules and schema/data tests in `dbt_project/models/` for SQL models.
3. Ensure `ruff check .`, `pytest`, and `dbt test` all pass.
4. Fill out the [Pull Request Template](.github/PULL_REQUEST_TEMPLATE.md) with verification output.

## Code Style

- Python 3.11+ with type hints on public functions and classes.
- Line length max 100 characters, enforced by `ruff`.
- SQL models follow standard dbt conventions: CTEs (`source` -> `renamed` -> `final`), lowercase keywords or consistent formatting, and documented YAML schemas.
