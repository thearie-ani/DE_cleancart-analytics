"""Thin wrapper around the Airflow 2.x stable REST API."""
import requests

from components.config import AIRFLOW_API_URL, AIRFLOW_AUTH, DAG_ID

BASE = f"{AIRFLOW_API_URL}/dags/{DAG_ID}"


def dag_run_id(run_id: str) -> str:
    return f"manual__{run_id}"


def _get(url, **kw):
    r = requests.get(url, auth=AIRFLOW_AUTH, timeout=10, **kw)
    r.raise_for_status()
    return r


def trigger(run_id: str, conf: dict) -> dict:
    r = requests.post(f"{BASE}/dagRuns", auth=AIRFLOW_AUTH, timeout=10,
                      json={"dag_run_id": dag_run_id(run_id), "conf": conf})
    r.raise_for_status()
    return r.json()


def list_dag_runs(limit=25) -> list[dict]:
    return _get(f"{BASE}/dagRuns", params={"order_by": "-start_date", "limit": limit}).json()["dag_runs"]


def get_dag_run(run_id: str) -> dict:
    return _get(f"{BASE}/dagRuns/{dag_run_id(run_id)}").json()


def task_instances(run_id: str) -> list[dict]:
    return _get(f"{BASE}/dagRuns/{dag_run_id(run_id)}/taskInstances").json()["task_instances"]


def task_log(run_id: str, task_id: str, try_number: int) -> str:
    r = _get(f"{BASE}/dagRuns/{dag_run_id(run_id)}/taskInstances/{task_id}/logs/{max(try_number, 1)}",
             headers={"Accept": "text/plain"})
    return r.text
