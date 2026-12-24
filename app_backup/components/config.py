"""Central settings. Everything can be overridden with environment variables (set in docker-compose)."""
import os
import sys
from pathlib import Path

ROOT = Path(os.getenv("PROJECT_ROOT", Path(__file__).resolve().parents[2]))
if str(ROOT) not in sys.path:  # lets us `import pipeline.auth` (Task 4)
    sys.path.insert(0, str(ROOT))

_data_dir = Path(os.getenv("DATA_DIR", "./data"))
DATA = _data_dir if _data_dir.is_absolute() else ROOT / _data_dir
MAPPINGS = ROOT / "configs" / "mappings"
LANDING = DATA / "landing"  # uploaded files wait here for the DAG (see README)

# Names follow .env.example
DB_URL = os.getenv("DATABASE_URL") or (
    "postgresql+psycopg2://{u}:{p}@{h}:{port}/{db}".format(
        u=os.getenv("POSTGRES_USER", "cleancart"), p=os.getenv("POSTGRES_PASSWORD", ""),
        h=os.getenv("POSTGRES_HOST", "postgres"), port=os.getenv("POSTGRES_PORT", "5432"),
        db=os.getenv("POSTGRES_DB", "cleancart_dw")))
AIRFLOW_API_URL = os.getenv(
    "AIRFLOW_API_URL",
    "http://airflow-apiserver:8080/api/v2"
).rstrip("/")

AIRFLOW_AUTH_URL = os.getenv(
    "AIRFLOW_AUTH_URL",
    "http://airflow-apiserver:8080/auth/token"
)

AIRFLOW_AUTH = (
    os.getenv("AIRFLOW_ADMIN_USER", "admin"),
    os.getenv("AIRFLOW_ADMIN_PASSWORD", "")
)
DAG_ID = os.getenv("AIRFLOW_DAG_ID", "retail_etl_dag")
# Shared contract (Day 1)
INTERNAL_COLUMNS = ["invoice_no", "stock_code", "description", "quantity",
                    "invoice_date", "unit_price", "customer_id", "country"]
TASKS = ["check_new_data", "ingest_raw", "transform_spark",
         "quality_checks", "load_warehouse", "refresh_marts"]

ROLES = ["ADMIN", "OPERATOR", "ANALYST", "VIEWER"]
OPS = ["ADMIN", "OPERATOR"]
STAFF = ["ADMIN", "OPERATOR", "ANALYST"]
