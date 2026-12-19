# Airflow 3 & Docker Infrastructure (Task 1)

Owned by branch `feat/infra-airflow` (`docker-compose.yml` and `airflow/`).

## Services Started by `docker compose up -d`

| Service | Port | Purpose |
| --- | --- | --- |
| `postgres` | `5432` | PostgreSQL 16 hosting both `cleancart_dw` (`auth`, `audit`, `dw`, `mart`) and `airflow` metadata DB |
| `warehouse-init` | — | One-shot loader that runs `warehouse/*.sql` once Task 4 adds DDL scripts (safely skips if empty) |
| `airflow-init` | — | One-shot `airflow db migrate` + writes SimpleAuthManager `passwords.json` from `.env` |
| `airflow-apiserver` | `8080` | **Airflow 3.3.2** modern React UI & REST API (`/api/v2`, JWT auth) |
| `airflow-dag-processor` | — | Parses DAG files inside `airflow/dags/` |
| `airflow-scheduler` | — | Executes `retail_etl_dag` tasks using `LocalExecutor` |
| `streamlit` | `8501` | Runs `app/Home.py` once Task 5 merges (shows a status page until then) |

## Quick Start

```bash
cp .env.example .env
# Edit passwords in .env if desired (for Linux/macOS also run: mkdir -p airflow/logs)
docker compose up -d --build
docker compose ps
```

- **Airflow 3 UI:** http://localhost:8080 (login with `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` from `.env`)
- **Streamlit UI:** http://localhost:8501

*(Optional: set `AIRFLOW_PORT=8081` in `.env` if port `8080` is already used by another project.)*

## Verify the 6-Task DAG End-to-End

DAG ID: `retail_etl_dag`

```text
check_new_data -> ingest_raw -> transform_spark -> quality_checks -> load_warehouse -> refresh_marts
```

### 1. Trigger via Airflow 3 REST API (`/api/v2` + JWT Token)

```bash
# Step 1: get JWT token
TOKEN=$(curl -s -X POST "http://localhost:8080/auth/token" \
  -H "Content-Type: application/json" \
  -d '{"username": "admin", "password": "change_me_in_env"}' | python -c "import sys,json; print(json.load(sys.stdin)['access_token'])")

# Step 2: trigger a normal run
curl -X POST "http://localhost:8080/api/v2/dags/retail_etl_dag/dagRuns" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"logical_date": null, "conf": {"dataset_id": "uci_online_retail"}}'
```

### 2. Visible failure -> automatic retry -> success test

In Airflow UI, click **`retail_etl_dag` -> Trigger** and set:
- `dataset_id`: `uci_online_retail`
- `simulate_failure_task`: `transform_spark`
- `simulate_failure_attempts`: `1`

In the Airflow UI, `transform_spark` will fail on attempt 1 (`[SIMULATED FAILURE]`), wait 30s (`UP_FOR_RETRY`), retry on attempt 2, and succeed. Set `simulate_failure_attempts` to `99` to demonstrate exhausted retries ending in `FAILED`.

### 3. Monitor runs from Streamlit (Task 5 Note)

Inside the Docker network, Airflow 3 uses:
- **Token URL:** `http://airflow-apiserver:8080/auth/token` (`AIRFLOW_AUTH_URL`)
- **REST API base URL:** `http://airflow-apiserver:8080/api/v2` (`AIRFLOW_API_URL`)

*(Airflow 3 replaced Airflow 2's `airflow-webserver:8080/api/v1` Basic Auth with `airflow-apiserver:8080/api/v2` Bearer JWT tokens.)*
