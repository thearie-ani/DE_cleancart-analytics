# Airflow & Docker Infrastructure (Task 1)

Owned by branch `feat/infra-airflow` (`docker-compose.yml` and `airflow/`).

## Services Started by `docker compose up -d`

| Service | Port | Purpose |
| --- | --- | --- |
| `postgres` | `5432` | PostgreSQL 16 hosting both `cleancart_dw` (`auth`, `audit`, `dw`, `mart`) and `airflow` metadata DB |
| `warehouse-init` | — | One-shot loader that runs `warehouse/*.sql` once Task 4 adds DDL scripts (safely skips if empty) |
| `airflow-init` | — | One-shot `airflow db migrate` + creates the Airflow admin user |
| `airflow-webserver` | `8080` | Airflow UI and REST API (`/api/v1`, Basic Auth enabled) |
| `airflow-scheduler` | — | Executes `retail_etl_dag` tasks using `LocalExecutor` |
| `streamlit` | `8501` | Runs `app/Home.py` once Task 5 merges (shows a status page until then) |

## Quick Start

```bash
cp .env.example .env
# Edit passwords in .env if desired (for Linux/macOS also run: mkdir -p airflow/logs)
docker compose up -d --build
docker compose ps
```

- **Airflow UI:** http://localhost:8080 (default user from `.env`: `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD`)
- **Streamlit UI:** http://localhost:8501

## Verify the 6-Task DAG End-to-End

DAG ID: `retail_etl_dag`

```text
check_new_data -> ingest_raw -> transform_spark -> quality_checks -> load_warehouse -> refresh_marts
```

### 1. Normal run (UI or REST API)

```bash
curl -u admin:change_me_in_env \
  -X POST "http://localhost:8080/api/v1/dags/retail_etl_dag/dagRuns" \
  -H "Content-Type: application/json" \
  -d '{"conf": {"dataset_id": "uci_online_retail"}}'
```

### 2. Visible failure -> automatic retry -> success test

```bash
curl -u admin:change_me_in_env \
  -X POST "http://localhost:8080/api/v1/dags/retail_etl_dag/dagRuns" \
  -H "Content-Type: application/json" \
  -d '{"conf": {"dataset_id": "uci_online_retail", "simulate_failure_task": "transform_spark", "simulate_failure_attempts": 1}}'
```

In the Airflow UI, `transform_spark` will fail on attempt 1 (`[SIMULATED FAILURE]`), wait 30s (`UP_FOR_RETRY`), retry on attempt 2, and succeed. Set `"simulate_failure_attempts": 99` to demonstrate exhausted retries ending in `FAILED`.

### 3. Monitor runs from Streamlit (Task 5)

Inside the Docker network, Streamlit reaches Airflow at `http://airflow-webserver:8080/api/v1` using Basic Auth (`AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD`).
