# CleanCart Analytics

Automated Retail Sales Data Pipeline and Data Warehouse — from raw sales files (`.xlsx` / `.csv`) to audited, clean data, a Star Schema warehouse, and interactive dashboards.

## Project Structure

```text
DE_cleancart-analytics/
├── configs/mappings/       # YAML column mappings per dataset (UCI + 2 extra datasets)
├── data/
│   ├── sample/             # Small sample file for fast dev & automated tests
│   ├── landing/            # Uploaded raw files waiting for processing (gitignored)
│   ├── raw/                # Immutable raw Parquet + SHA-256 manifest per run (gitignored)
│   └── processed/          # Clean, separated, and rejected Parquet outputs (gitignored)
├── airflow/dags/           # 6-task Apache Airflow DAG
├── pipeline/               # Core Python & PySpark ETL + Auth modules
├── warehouse/              # PostgreSQL DDL (auth, audit, dw star schema, mart views)
├── app/                    # Streamlit + Plotly web application
│   ├── components/         # Shared sidebar, pipeline diagram, Airflow API client
│   └── pages/              # Multi-page Streamlit UI
└── tests/                  # Automated pytest suite
```

## Git Workflow for the Team

- `main`: Stable, demo-ready branch (only merged from `dev` after full testing).
- `dev`: Shared integration branch (all Pull Requests merge here).
- Feature branches (created from `dev`):
  1. `feat/infra-airflow`
  2. `feat/ingest-configs`
  3. `feat/spark-transform`
  4. `feat/warehouse-quality`
  5. `feat/streamlit-ui`
  6. `feat/tests-docs`

### How Each Member Starts Working

```bash
git clone https://github.com/thearie-ani/DE_cleancart-analytics.git
cd DE_cleancart-analytics
git checkout <your-assigned-branch>
git pull origin dev
```

Before opening a Pull Request to `dev`, always merge the latest `dev` into your branch and make sure no `.env` or raw data files are tracked.

See [TEAM_TASKS.md](TEAM_TASKS.md) for the 6 member task descriptions and shared contracts.
