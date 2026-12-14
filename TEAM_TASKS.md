# CleanCart Analytics — Team Task Division (6 Members)

> **Important:** Assign Member 1–6 to your teammates when ready. Each member works on a dedicated branch and owns separate folders to prevent Git merge conflicts.

---

## Shared Contracts (Agree on Day 1 Before Coding)

1. **Standard Internal Column Names:**
   `invoice_no`, `stock_code`, `description`, `quantity`, `invoice_date`, `unit_price`, `customer_id`, `country`
2. **Data File Layout per `run_id`:**
   - Raw copy: `data/raw/<run_id>/raw.parquet` + `manifest.json`
   - Processed outputs: `data/processed/<run_id>/kept.parquet`, `separated.parquet`, `rejected.parquet`
3. **Database Schemas:**
   - `audit` (`etl_runs`, `quality_checks`, `rejected_rows`, `separated_records`)
   - `dw` (`dim_date`, `dim_product`, `dim_customer` with `0 = GUEST`, `dim_country`, `fact_sales`)
   - `mart` (`v_sales_monthly`, `v_product_top`, `v_customer_summary`, `v_country_summary`)
4. **Row Accounting Formula:**
   `Raw Rows == Kept Rows + Separated Returns + Separated Fees + Rejected Rows`

---

## The 6 Tasks

### Task 1 — Infrastructure, Docker & Apache Airflow Orchestration
- **Branch:** `feat/infra-airflow`
- **Owned Files:** `docker-compose.yml`, `airflow/dags/`
- **What to Do:**
  - Set up `docker-compose.yml` running PostgreSQL (warehouse + Airflow metadata), Apache Airflow, and Streamlit with shared `data/` and `configs/` volumes.
  - Build the 6-task Airflow DAG (`check_new_data` -> `ingest_raw` -> `transform_spark` -> `quality_checks` -> `load_warehouse` -> `refresh_marts`).
  - Configure automatic task retries, error logging, and Airflow REST API access so Streamlit can trigger and monitor runs.
- **Done When:** `docker compose up -d` starts cleanly and the DAG runs end-to-end (including a visible failure/retry test).

### Task 2 — Ingestion, Schema Validation & Dataset Mappings
- **Branch:** `feat/ingest-configs`
- **Owned Files:** `configs/mappings/`, `pipeline/config.py`, `pipeline/ingest.py`
- **What to Do:**
  - Create YAML column-mapping configs for the primary UCI Online Retail dataset and 2 additional compatible sales datasets.
  - Build ingestion logic that validates required columns against the YAML config (returning clear errors when a column is missing), computes a SHA-256 checksum, archives the raw file unchanged, and converts `.xlsx`/`.csv` into Parquet.
- **Done When:** Valid files convert cleanly to `data/raw/<run_id>/raw.parquet` and invalid/missing-column files fail fast with a readable error message.

### Task 3 — PySpark Cleaning, Classification & Enrichment
- **Branch:** `feat/spark-transform`
- **Owned Files:** `pipeline/transform_spark.py`
- **What to Do:**
  - Read raw Parquet in PySpark (`local[*]`), apply YAML column mappings, and assign every row exactly one outcome:
    - `REJECTED` (exact duplicates, missing keys/dates, `unit_price <= 0`, negative quantity on non-cancelled rows)
    - `SEPARATED_RETURN` (cancellations/returns such as `'C'` invoices)
    - `SEPARATED_FEE` (non-product lines like `POST`, `DOT`, `M`, `BANK CHARGES`)
    - `KEPT` (valid sales; missing `customer_id` mapped to `"GUEST"`, missing descriptions handled, `line_revenue` & time fields added, large outliers flagged `is_outlier = True`)
  - Write `kept.parquet`, `separated.parquet`, and `rejected.parquet`, plus sample before/after rows per rule.
- **Done When:** All 541,909 UCI rows are processed and `Raw == Kept + Separated + Rejected` holds with 0 missing rows.

### Task 4 — Data Warehouse (Star Schema), Quality & Marts
- **Branch:** `feat/warehouse-quality`
- **Owned Files:** `warehouse/`, `pipeline/quality.py`, `pipeline/load_warehouse.py`, `pipeline/build_marts.py`
- **What to Do:**
  - Create PostgreSQL DDL scripts for `audit.*`, `dw.*` (1 `fact_sales` + 4 dimensions `dim_date`, `dim_product`, `dim_customer`, `dim_country`), and `mart.*` views.
  - Implement quality & reconciliation checks (`audit.quality_checks`) and run audit logging (`audit.etl_runs`).
  - Build an idempotent warehouse loader (delete-by-`run_id` inside a transaction before insert) so re-running the same file never creates duplicate rows.
- **Done When:** Star schema loads cleanly, `mart` views return fast summaries, and running the same `run_id` twice results in zero duplicates.

### Task 5 — Streamlit Web Application & Interactive Dashboards
- **Branch:** `feat/streamlit-ui`
- **Owned Files:** `app/` (`Home.py`, `components/`, `pages/`)
- **What to Do:**
  - Build a multi-page Streamlit + Plotly app with a shared sidebar selector for **Dataset** and **Run ID** so results are never mixed.
  - Include:
    1. **Home / Overview:** 5-stage visual pipeline diagram with live counts + plain-English glossary for non-technical users.
    2. **Upload & Run:** Upload `.xlsx`/`.csv`, pick YAML mapping, trigger Airflow DAG, and watch live task status.
    3. **Pipeline & Raw:** Airflow run history, error logs, raw SHA-256 manifest, raw data preview.
    4. **Quality & Before/After:** Rule breakdown, sample before/after row inspector, and **Download Rejected CSV**.
    5. **Warehouse & Dashboards:** Star schema row counts, reconciliation check badge, and Sales / Products / Customers (with Guest toggle) / Countries (with Outlier toggle) charts.
- **Done When:** A user can inspect the pre-loaded UCI run, upload a new file, view rejected rows, and explore all dashboards smoothly.

### Task 6 — Automated Testing, Extra Datasets & Documentation
- **Branch:** `feat/tests-docs`
- **Owned Files:** `tests/`, `data/sample/`, `README.md`, `pyproject.toml`
- **What to Do:**
  - Prepare the 1,000-row sample dataset (`data/sample/`) and validate 2 extra compatible sales datasets (sources, licenses, edge cases).
  - Write `pytest` tests for: raw hash match, missing-column error handling, every cleaning rule on synthetic rows, Spark-vs-Pandas parity on the sample dataset, idempotency (double-run check), and warehouse-to-dashboard reconciliation.
  - Configure `ruff` linting, finalize documentation, and prepare the demo script and backup screenshots.
- **Done When:** `pytest` and `ruff check .` pass 100%, all 3 datasets are verified, and the demo checklist is complete.
