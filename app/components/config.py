"""Central settings. Names follow .env.example / docker-compose.yml."""
import os
import sys
from pathlib import Path

ROOT = Path(os.getenv("PROJECT_ROOT", Path(__file__).resolve().parents[2]))
if str(ROOT) not in sys.path:  # lets us `import pipeline.auth` (Task 4) and `pipeline.config` (Task 2)
    sys.path.insert(0, str(ROOT))

_data_dir = Path(os.getenv("DATA_DIR", "./data"))
DATA = _data_dir if _data_dir.is_absolute() else ROOT / _data_dir
LANDING = DATA / "landing"  # uploaded files wait here; the DAG reads conf["source_file"] from this folder
MAPPINGS = Path(os.getenv("CONFIGS_DIR", ROOT / "configs")) / "mappings"

# Airflow 3 REST API (JWT token login), same variables as docker-compose.yml
AIRFLOW_API_URL = os.getenv("AIRFLOW_API_URL", "http://localhost:8080/api/v2").rstrip("/")
AIRFLOW_AUTH_URL = os.getenv("AIRFLOW_AUTH_URL", AIRFLOW_API_URL.rsplit("/api/", 1)[0] + "/auth/token")
AIRFLOW_USER = os.getenv("AIRFLOW_ADMIN_USER", "admin")
AIRFLOW_PASSWORD = os.getenv("AIRFLOW_ADMIN_PASSWORD", "cleancart_admin_pass")
DAG_ID = os.getenv("AIRFLOW_DAG_ID", "retail_etl_dag")

# Shared contract (Day 1), in display order
INTERNAL_COLUMNS = ["invoice_no", "stock_code", "description", "quantity",
                    "invoice_date", "unit_price", "customer_id", "country"]
MUST_MAP = ["invoice_no", "quantity", "invoice_date", "unit_price"]
TASKS = ["check_new_data", "ingest_raw", "transform_spark",
         "quality_checks", "load_warehouse", "refresh_marts"]
