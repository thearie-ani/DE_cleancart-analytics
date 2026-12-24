
"""Airflow 3 REST API client using JWT authentication."""
from datetime import datetime, timezone
import time
import requests

from components.config import (
    AIRFLOW_API_URL,
    AIRFLOW_AUTH_URL,
    AIRFLOW_AUTH,
    DAG_ID,
)

BASE = f"{AIRFLOW_API_URL}/dags/{DAG_ID}"

_TOKEN = None
_TOKEN_TIME = 0
TOKEN_CACHE_SECONDS = 300


def dag_run_id(run_id: str) -> str:
    return f"manual__{run_id}"


def _get_token():
    """Obtain and temporarily cache an Airflow JWT token."""
    global _TOKEN, _TOKEN_TIME

    if _TOKEN and time.monotonic() - _TOKEN_TIME < TOKEN_CACHE_SECONDS:
        return _TOKEN

    username, password = AIRFLOW_AUTH

    if not username or not password:
        raise RuntimeError("Airflow API username or password is missing.")

    response = requests.post(
        AIRFLOW_AUTH_URL,
        json={
            "username": username,
            "password": password,
        },
        timeout=10,
    )
    if not response.ok:
        raise RuntimeError(
            f"Airflow API error {response.status_code}: {response.text}"
        )

    token = response.json().get("access_token")

    if not token:
        raise RuntimeError("Airflow did not return an access token.")

    _TOKEN = token
    _TOKEN_TIME = time.monotonic()

    return _TOKEN


def _request(method, url, **kwargs):
    """Send an Airflow API request using Bearer authentication."""
    global _TOKEN

    for attempt in range(2):
        token = _get_token()

        headers = kwargs.pop("headers", {})
        headers = {
            **headers,
            "Authorization": f"Bearer {token}",
        }

        response = requests.request(
            method,
            url,
            headers=headers,
            timeout=10,
            **kwargs,
        )

        if response.status_code == 401 and attempt == 0:
            _TOKEN = None
            continue

        if not response.ok:
            raise RuntimeError(
                f"Airflow API error {response.status_code}: {response.text}"
            )

        return response

    raise RuntimeError("Airflow API authentication failed.")


def _get(url, **kwargs):
    return _request("GET", url, **kwargs)


def trigger(run_id: str, conf: dict) -> dict:
    response = _request(
        "POST",
        f"{BASE}/dagRuns",
        json={
            "dag_run_id": dag_run_id(run_id),
            "logical_date": datetime.now(timezone.utc).isoformat(),
            "conf": conf,
        },
    )
    return response.json()

def list_dag_runs(limit=25) -> list[dict]:
    return _get(
        f"{BASE}/dagRuns",
        params={
            "order_by": "-start_date",
            "limit": limit,
        },
    ).json()["dag_runs"]


def get_dag_run(run_id: str) -> dict:
    return _get(
        f"{BASE}/dagRuns/{dag_run_id(run_id)}"
    ).json()


def task_instances(run_id: str) -> list[dict]:
    return _get(
        f"{BASE}/dagRuns/{dag_run_id(run_id)}/taskInstances"
    ).json()["task_instances"]


def task_log(run_id: str, task_id: str, try_number: int) -> str:
    response = _get(
        f"{BASE}/dagRuns/{dag_run_id(run_id)}/taskInstances/"
        f"{task_id}/logs/{max(try_number, 1)}",
        headers={"Accept": "text/plain"},
    )
    return response.text
