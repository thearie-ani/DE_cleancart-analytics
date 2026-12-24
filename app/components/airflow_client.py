"""Thin wrapper around the Airflow 3 REST API (/api/v2, JWT bearer token)."""
import requests
import streamlit as st

from components.config import (
    AIRFLOW_API_URL,
    AIRFLOW_AUTH_URL,
    AIRFLOW_PASSWORD,
    AIRFLOW_USER,
    DAG_ID,
)

BASE = f"{AIRFLOW_API_URL}/dags/{DAG_ID}"


def make_dag_run_id(run_id: str) -> str:
    return f"app__{run_id}"


@st.cache_data(ttl=600, show_spinner=False)
def _token() -> str:
    r = requests.post(AIRFLOW_AUTH_URL, json={"username": AIRFLOW_USER, "password": AIRFLOW_PASSWORD}, timeout=10)
    r.raise_for_status()
    return r.json()["access_token"]


def _headers(extra=None) -> dict:
    return {"Authorization": f"Bearer {_token()}", **(extra or {})}


def _get(path, **kw):
    r = requests.get(f"{BASE}{path}", headers=_headers(kw.pop("headers", None)), timeout=15, **kw)
    r.raise_for_status()
    return r


def trigger(dag_run_id: str, conf: dict) -> dict:
    r = requests.post(f"{BASE}/dagRuns", headers=_headers(), timeout=15,
                      json={"dag_run_id": dag_run_id, "logical_date": None, "conf": conf})
    if not r.ok:
        raise RuntimeError(f"Airflow said {r.status_code}: {r.text[:300]}")
    return r.json()


def list_dag_runs(limit=25) -> list[dict]:
    return _get("/dagRuns", params={"order_by": "-start_date", "limit": limit}).json()["dag_runs"]


def get_dag_run(dag_run_id: str) -> dict:
    return _get(f"/dagRuns/{dag_run_id}").json()


def task_instances(dag_run_id: str) -> list[dict]:
    return _get(f"/dagRuns/{dag_run_id}/taskInstances").json()["task_instances"]


def task_log(dag_run_id: str, task_id: str, try_number: int) -> str:
    r = _get(f"/dagRuns/{dag_run_id}/taskInstances/{task_id}/logs/{max(try_number, 1)}",
             headers={"Accept": "application/json"})
    try:
        items = r.json().get("content", [])
    except ValueError:
        return r.text
    lines = []
    for it in items:
        if isinstance(it, dict):
            lines.append(f"{it.get('timestamp', '')} {it.get('level', '')} {it.get('event', '')}".strip())
        else:
            lines.append(str(it))
    return "\n".join(lines)
