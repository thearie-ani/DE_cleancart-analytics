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
   - `auth` (`users`: user accounts, roles, password hashes, failed login attempts)
   - `audit` (`etl_runs`, `quality_checks`, `rejected_rows`, `separated_records`)
   - `dw` (`dim_date`, `dim_product`, `dim_customer` with `0 = GUEST`, `dim_country`, `fact_sales`)
   - `mart` (`v_sales_monthly`, `v_product_top`, `v_customer_summary`, `v_country_summary`)
4. **Row Accounting Formula:**
   `Raw Rows == Kept Rows + Separated Returns + Separated Fees + Rejected Rows`
5. **User Roles & Access Control (4 Roles):**
   - `ADMIN`: Full access (manage users/unlock accounts, configs, upload/trigger, all reports & dashboards)
   - `OPERATOR`: Pipeline operator (upload files, map columns, trigger Airflow runs, view logs/raw/rejected, download rejected CSVs, view dashboards)
   - `ANALYST`: Business analyst (view Pipeline Overview, Quality/Before-After, Reconciliation, download rejected CSVs, view all dashboards)
   - `VIEWER`: Demo / read-only viewer (view Home 5-stage pipeline diagram + summary dashboards only)

---

## The 6 Tasks

### Task 1 — Infrastructure, Docker & Apache Airflow Orchestration
- **Branch:** `feat/infra-airflow`
- **Owned Files:** `docker-compose.yml`, `airflow/dags/`
- **What to Do:**
  - Set up `docker-compose.yml` running PostgreSQL (warehouse + auth + Airflow metadata), Apache Airflow, and Streamlit with shared `data/` and `configs/` volumes.
  - Build the 6-task Airflow DAG (`check_new_data` -> `ingest_raw` -> `transform_spark` -> `quality_checks` -> `load_warehouse` -> `refresh_marts`).
  - Configure automatic task retries, error logging, and Airflow REST API access so Streamlit can trigger and monitor runs.
- **Done When:** `docker compose up -d` starts cleanly and the DAG runs end-to-end (including a visible failure/retry test).

### Task 2 — Ingestion, Schema Validation & Dataset Mappings
- **Branch:** `feat/ingest-configs`
- **Owned Files:** `configs/mappings/`, `pipeline/config.py`, `pipeline/ingest.py`
- **What to Do:**
  - Create YAML column-mapping configs for the primary UCI Online Retail dataset and 2 additional compatible sales datasets (plus support saving custom mapping configs from the UI).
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

### Task 4 — Data Warehouse (Star Schema), Auth DB, Quality & Marts
- **Branch:** `feat/warehouse-quality`
- **Owned Files:** `warehouse/`, `pipeline/quality.py`, `pipeline/load_warehouse.py`, `pipeline/build_marts.py`, `pipeline/auth.py`
- **What to Do:**
  - Create PostgreSQL DDL scripts for `auth.users`, `audit.*`, `dw.*` (1 `fact_sales` + 4 dimensions `dim_date`, `dim_product`, `dim_customer`, `dim_country`), and `mart.*` views.
  - Seed 4 default demo accounts (`admin`, `operator`, `analyst`, `viewer`) and implement `pipeline/auth.py` (password policy validation, PBKDF2/bcrypt hashing, failed-login lockout after 3–5 attempts, user sign-up/unlock helpers).
  - Implement quality & reconciliation checks (`audit.quality_checks`), run audit logging (`audit.etl_runs`), and an idempotent warehouse loader (delete-by-`run_id` inside a transaction before insert).
- **Done When:** Star schema + auth tables initialize cleanly, seeded logins work, marts query fast, and running the same `run_id` twice results in zero duplicates.

### Task 5 — Streamlit Web Application, Login/Sign-Up & Interactive Dashboards
- **Branch:** `feat/streamlit-ui`
- **Owned Files:** `app/` (`Home.py`, `components/`, `pages/`)
- **What to Do:**
  - Build Login / Sign-Up screen (with password-rule feedback, Sign Out button, Admin user-management/unlock panel, and role-based UI access control for `ADMIN`, `OPERATOR`, `ANALYST`, `VIEWER`).
  - Add a shared sidebar selector for **Dataset** and **Run ID** on every page so results are never mixed.
  - Build all pages:
    1. **Home / Overview:** 5-stage visual pipeline diagram with live counts + plain-English glossary for non-technical users.
    2. **Upload & Run (`ADMIN`, `OPERATOR`):** Upload `.xlsx`/`.csv`, pick or map YAML columns, trigger Airflow DAG, and watch live task status.
    3. **Pipeline & Raw (`ADMIN`, `OPERATOR`, `ANALYST`):** Airflow run history, error logs, raw SHA-256 manifest, raw data preview.
    4. **Quality & Before/After (`ADMIN`, `OPERATOR`, `ANALYST`):** Rule breakdown, sample before/after row inspector, and **Download Rejected CSV**.
    5. **Warehouse & Dashboards (All roles; `VIEWER` summary-only):** Star schema row counts, reconciliation check badge, and Sales / Products / Customers (with Guest toggle) / Countries (with Outlier toggle) charts.
- **Done When:** Users can sign up/sign in according to their role, inspect the pre-loaded UCI run, upload a new file (as Operator/Admin), view rejected rows, and explore dashboards smoothly.

### Task 6 — Automated Testing, Extra Datasets & Documentation
- **Branch:** `feat/tests-docs`
- **Owned Files:** `tests/`, `data/sample/`, `README.md`, `pyproject.toml`
- **What to Do:**
  - Prepare the 1,000-row sample dataset (`data/sample/`) and validate 2 extra compatible sales datasets (sources, licenses, edge cases).
  - Write `pytest` tests for: raw hash match, missing-column error handling, every cleaning rule on synthetic rows, Spark-vs-Pandas parity on the sample dataset, idempotency (double-run check), warehouse-to-dashboard reconciliation, and **auth rules** (password policy, wrong-password lockout, role permissions).
  - Configure `ruff` linting, finalize documentation, and prepare the demo script and backup screenshots.
- **Done When:** `pytest` and `ruff check .` pass 100%, all 3 datasets and auth flows are verified, and the demo checklist is complete.
