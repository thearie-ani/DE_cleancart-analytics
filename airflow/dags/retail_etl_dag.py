"""CleanCart Analytics — 6-Task Apache Airflow ETL DAG.

Orchestrates the end-to-end retail sales pipeline in strict order:
    check_new_data -> ingest_raw -> transform_spark
    -> quality_checks -> load_warehouse -> refresh_marts

Design notes:
- Owned by Task 1 (branch: feat/infra-airflow).
- Supports manual triggers and Airflow REST API triggers from Streamlit (Task 5)
  via ``dag_run.conf`` parameters.
- Supports controlled failure/retry demonstrations by passing
  ``simulate_failure_task`` (e.g. "transform_spark") and
  ``simulate_failure_attempts`` (default: 1) in ``dag_run.conf``.
- Gracefully runs in placeholder mode (passing XCom metadata through all 6 tasks)
  until Tasks 2–4 merge their modules under ``pipeline/``.
"""

from __future__ import annotations

import importlib
import logging
import os
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator

LOGGER = logging.getLogger("cleancart.airflow.retail_etl_dag")

# Shared container paths (mounted via docker-compose.yml)
DATA_DIR = Path(os.getenv("DATA_DIR", "/opt/cleancart/data"))
CONFIGS_DIR = Path(os.getenv("CONFIGS_DIR", "/opt/cleancart/configs"))
WAREHOUSE_DIR = Path(os.getenv("WAREHOUSE_DIR", "/opt/cleancart/warehouse"))

# Optional cron schedule (default: None = manual / REST API trigger only)
_ENV_SCHEDULE = os.getenv("AIRFLOW_DAG_SCHEDULE", "").strip()
DAG_SCHEDULE: str | None = _ENV_SCHEDULE if _ENV_SCHEDULE else None

DEFAULT_DATASET_ID = "uci_online_retail"


# ---------------------------------------------------------------------------
# Helper utilities
# ---------------------------------------------------------------------------


def _sanitize_run_id(value: str) -> str:
    """Convert an Airflow run_id into a filesystem- and Spark-safe identifier."""
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "_", value.strip())
    return cleaned.strip("_") or datetime.now(timezone.utc).strftime("run_%Y%m%dT%H%M%SZ")


def _get_run_context(context: dict[str, Any]) -> dict[str, Any]:
    """Extract normalized run parameters from ``dag_run.conf``."""
    dag_run = context.get("dag_run")
    conf = dict(getattr(dag_run, "conf", None) or {})
    airflow_run_id = str(getattr(dag_run, "run_id", None) or context.get("run_id", "manual_run"))

    dataset_id = str(conf.get("dataset_id") or DEFAULT_DATASET_ID).strip()
    raw_run_id = str(conf.get("run_id") or airflow_run_id)
    run_id = _sanitize_run_id(raw_run_id)
    source_file = conf.get("source_file")
    config_path = conf.get("config_path") or str(CONFIGS_DIR / "mappings" / f"{dataset_id}.yaml")

    return {
        "airflow_run_id": airflow_run_id,
        "run_id": run_id,
        "dataset_id": dataset_id,
        "source_file": str(source_file).strip() if source_file else None,
        "config_path": str(config_path),
        "landing_dir": str(DATA_DIR / "landing"),
        "raw_dir": str(DATA_DIR / "raw" / run_id),
        "processed_dir": str(DATA_DIR / "processed" / run_id),
        "warehouse_dir": str(WAREHOUSE_DIR),
        "simulate_failure_task": str(conf.get("simulate_failure_task") or "").strip(),
        "simulate_failure_attempts": int(conf.get("simulate_failure_attempts") or 1),
    }


def _maybe_simulate_failure(task_id: str, context: dict[str, Any]) -> None:
    """Trigger a controlled exception for Airflow retry/failure verification.

    Example ``dag_run.conf``:
      - Fail once, auto-retry, then succeed:
        ``{"simulate_failure_task": "transform_spark", "simulate_failure_attempts": 1}``
      - Exhaust all retries and end in FAILED:
        ``{"simulate_failure_task": "transform_spark", "simulate_failure_attempts": 99}``
    """
    run_ctx = _get_run_context(context)
    target = run_ctx["simulate_failure_task"]
    max_sim_attempts = run_ctx["simulate_failure_attempts"]
    ti = context.get("ti")
    try_number = int(getattr(ti, "try_number", 1) or 1)

    if target and target == task_id and try_number <= max_sim_attempts:
        message = (
            f"[SIMULATED FAILURE] task={task_id} run_id={run_ctx['run_id']} "
            f"attempt={try_number}/{max_sim_attempts} — raised intentionally to verify "
            "Airflow failure logging and automatic retry behavior."
        )
        LOGGER.error(message)
        raise RuntimeError(message)


def _try_load_callable(module_name: str, candidate_names: tuple[str, ...]) -> Callable[..., Any] | None:
    """Return the first matching callable from a teammate pipeline module, if present."""
    try:
        module = importlib.import_module(module_name)
    except ModuleNotFoundError as exc:
        # Only fall back if the target module itself has not been added yet
        if exc.name in (module_name, module_name.split(".")[0]):
            return None
        raise

    for name in candidate_names:
        fn = getattr(module, name, None)
        if callable(fn):
            return fn
    return None


def _ensure_dir(path_str: str) -> None:
    Path(path_str).mkdir(parents=True, exist_ok=True)


def _on_retry_callback(context: dict[str, Any]) -> None:
    """Log structured retry diagnostics whenever Airflow schedules a task retry."""
    ti = context.get("ti")
    exc = context.get("exception")
    LOGGER.warning(
        "[TASK RETRY] dag=%s task=%s run_id=%s try=%s/%s error=%r",
        getattr(ti, "dag_id", "unknown"),
        getattr(ti, "task_id", "unknown"),
        getattr(ti, "run_id", "unknown"),
        getattr(ti, "try_number", "?"),
        getattr(ti, "max_tries", "?"),
        exc,
    )


def _on_failure_callback(context: dict[str, Any]) -> None:
    """Log structured failure diagnostics when a task enters FAILED state."""
    ti = context.get("ti")
    exc = context.get("exception")
    LOGGER.error(
        "[TASK FAILED] dag=%s task=%s run_id=%s try=%s/%s error=%r",
        getattr(ti, "dag_id", "unknown"),
        getattr(ti, "task_id", "unknown"),
        getattr(ti, "run_id", "unknown"),
        getattr(ti, "try_number", "?"),
        getattr(ti, "max_tries", "?"),
        exc,
    )


# ---------------------------------------------------------------------------
# The 6 DAG tasks
# ---------------------------------------------------------------------------


def task_check_new_data(**context: Any) -> dict[str, Any]:
    """Task 1: Verify landing file exists and matches required YAML schema columns."""
    _maybe_simulate_failure("check_new_data", context)
    run_ctx = _get_run_context(context)
    LOGGER.info(
        "[check_new_data] Starting | run_id=%s dataset_id=%s source_file=%s config=%s",
        run_ctx["run_id"],
        run_ctx["dataset_id"],
        run_ctx["source_file"],
        run_ctx["config_path"],
    )

    _ensure_dir(run_ctx["landing_dir"])
    fn = _try_load_callable("pipeline.config", ("check_new_data", "validate_landing_file"))
    if fn is not None:
        result = fn(
            dataset_id=run_ctx["dataset_id"],
            run_id=run_ctx["run_id"],
            source_file=run_ctx["source_file"],
            config_path=run_ctx["config_path"],
            landing_dir=run_ctx["landing_dir"],
        )
        LOGGER.info("[check_new_data] Completed via pipeline.config | result=%s", result)
        return {"mode": "live", "run_id": run_ctx["run_id"], "dataset_id": run_ctx["dataset_id"], "result": result}

    LOGGER.info(
        "[check_new_data] [PLACEHOLDER] pipeline.config not installed yet (Task 2). "
        "Verified landing directory exists: %s",
        run_ctx["landing_dir"],
    )
    return {
        "mode": "placeholder",
        "run_id": run_ctx["run_id"],
        "dataset_id": run_ctx["dataset_id"],
        "source_file": run_ctx["source_file"],
        "config_path": run_ctx["config_path"],
        "landing_dir": run_ctx["landing_dir"],
        "raw_dir": run_ctx["raw_dir"],
        "processed_dir": run_ctx["processed_dir"],
    }


def task_ingest_raw(**context: Any) -> dict[str, Any]:
    """Task 2: Compute SHA-256, archive immutable raw copy, and convert to raw Parquet."""
    _maybe_simulate_failure("ingest_raw", context)
    run_ctx = _get_run_context(context)
    prev = context["ti"].xcom_pull(task_ids="check_new_data") or {}
    LOGGER.info(
        "[ingest_raw] Starting | run_id=%s dataset_id=%s prev_mode=%s",
        run_ctx["run_id"],
        run_ctx["dataset_id"],
        prev.get("mode", "unknown"),
    )

    _ensure_dir(run_ctx["raw_dir"])
    fn = _try_load_callable("pipeline.ingest", ("ingest_raw", "run_ingest"))
    if fn is not None:
        result = fn(
            dataset_id=run_ctx["dataset_id"],
            run_id=run_ctx["run_id"],
            source_file=run_ctx["source_file"],
            config_path=run_ctx["config_path"],
            raw_dir=run_ctx["raw_dir"],
        )
        LOGGER.info("[ingest_raw] Completed via pipeline.ingest | result=%s", result)
        return {"mode": "live", "run_id": run_ctx["run_id"], "raw_dir": run_ctx["raw_dir"], "result": result}

    raw_parquet = str(Path(run_ctx["raw_dir"]) / "raw.parquet")
    manifest_json = str(Path(run_ctx["raw_dir"]) / "manifest.json")
    LOGGER.info(
        "[ingest_raw] [PLACEHOLDER] pipeline.ingest not installed yet (Task 2). "
        "Target outputs: %s, %s",
        raw_parquet,
        manifest_json,
    )
    return {
        "mode": "placeholder",
        "run_id": run_ctx["run_id"],
        "dataset_id": run_ctx["dataset_id"],
        "raw_parquet": raw_parquet,
        "manifest_json": manifest_json,
    }


def task_transform_spark(**context: Any) -> dict[str, Any]:
    """Task 3: Run PySpark cleaning/classification and write kept/separated/rejected Parquet."""
    _maybe_simulate_failure("transform_spark", context)
    run_ctx = _get_run_context(context)
    prev = context["ti"].xcom_pull(task_ids="ingest_raw") or {}
    LOGGER.info(
        "[transform_spark] Starting | run_id=%s dataset_id=%s prev_mode=%s",
        run_ctx["run_id"],
        run_ctx["dataset_id"],
        prev.get("mode", "unknown"),
    )

    _ensure_dir(run_ctx["processed_dir"])
    fn = _try_load_callable("pipeline.transform_spark", ("transform_spark", "run_transform"))
    if fn is not None:
        result = fn(
            dataset_id=run_ctx["dataset_id"],
            run_id=run_ctx["run_id"],
            config_path=run_ctx["config_path"],
            raw_dir=run_ctx["raw_dir"],
            processed_dir=run_ctx["processed_dir"],
        )
        LOGGER.info("[transform_spark] Completed via pipeline.transform_spark | result=%s", result)
        return {
            "mode": "live",
            "run_id": run_ctx["run_id"],
            "processed_dir": run_ctx["processed_dir"],
            "result": result,
        }

    LOGGER.info(
        "[transform_spark] [PLACEHOLDER] pipeline.transform_spark not installed yet (Task 3). "
        "Target directory: %s (kept.parquet, separated.parquet, rejected.parquet)",
        run_ctx["processed_dir"],
    )
    return {
        "mode": "placeholder",
        "run_id": run_ctx["run_id"],
        "dataset_id": run_ctx["dataset_id"],
        "kept_parquet": str(Path(run_ctx["processed_dir"]) / "kept.parquet"),
        "separated_parquet": str(Path(run_ctx["processed_dir"]) / "separated.parquet"),
        "rejected_parquet": str(Path(run_ctx["processed_dir"]) / "rejected.parquet"),
    }


def task_quality_checks(**context: Any) -> dict[str, Any]:
    """Task 4: Enforce row accounting & quality gates before loading the warehouse."""
    _maybe_simulate_failure("quality_checks", context)
    run_ctx = _get_run_context(context)
    prev = context["ti"].xcom_pull(task_ids="transform_spark") or {}
    LOGGER.info(
        "[quality_checks] Starting | run_id=%s dataset_id=%s prev_mode=%s",
        run_ctx["run_id"],
        run_ctx["dataset_id"],
        prev.get("mode", "unknown"),
    )

    fn = _try_load_callable("pipeline.quality", ("run_quality_checks", "quality_checks"))
    if fn is not None:
        result = fn(
            dataset_id=run_ctx["dataset_id"],
            run_id=run_ctx["run_id"],
            raw_dir=run_ctx["raw_dir"],
            processed_dir=run_ctx["processed_dir"],
        )
        LOGGER.info("[quality_checks] Completed via pipeline.quality | result=%s", result)
        return {"mode": "live", "run_id": run_ctx["run_id"], "result": result}

    LOGGER.info(
        "[quality_checks] [PLACEHOLDER] pipeline.quality not installed yet (Task 4). "
        "Would verify: Raw Rows == Kept + Separated Returns + Separated Fees + Rejected."
    )
    return {"mode": "placeholder", "run_id": run_ctx["run_id"], "passed": True}


def task_load_warehouse(**context: Any) -> dict[str, Any]:
    """Task 5: Idempotently load dimensions and fact_sales inside a DB transaction."""
    _maybe_simulate_failure("load_warehouse", context)
    run_ctx = _get_run_context(context)
    prev = context["ti"].xcom_pull(task_ids="quality_checks") or {}
    LOGGER.info(
        "[load_warehouse] Starting | run_id=%s dataset_id=%s quality_passed=%s",
        run_ctx["run_id"],
        run_ctx["dataset_id"],
        prev.get("passed", "unknown"),
    )

    fn = _try_load_callable("pipeline.load_warehouse", ("load_warehouse", "run_load"))
    if fn is not None:
        result = fn(
            dataset_id=run_ctx["dataset_id"],
            run_id=run_ctx["run_id"],
            raw_dir=run_ctx["raw_dir"],
            processed_dir=run_ctx["processed_dir"],
        )
        LOGGER.info("[load_warehouse] Completed via pipeline.load_warehouse | result=%s", result)
        return {"mode": "live", "run_id": run_ctx["run_id"], "result": result}

    LOGGER.info(
        "[load_warehouse] [PLACEHOLDER] pipeline.load_warehouse not installed yet (Task 4). "
        "Would delete existing run_id=%s rows in transaction before inserting dims + fact_sales.",
        run_ctx["run_id"],
    )
    return {"mode": "placeholder", "run_id": run_ctx["run_id"], "dataset_id": run_ctx["dataset_id"]}


def task_refresh_marts(**context: Any) -> dict[str, Any]:
    """Task 6: Refresh analytical mart views/tables and mark audit.etl_runs as SUCCESS."""
    _maybe_simulate_failure("refresh_marts", context)
    run_ctx = _get_run_context(context)
    prev = context["ti"].xcom_pull(task_ids="load_warehouse") or {}
    LOGGER.info(
        "[refresh_marts] Starting | run_id=%s dataset_id=%s prev_mode=%s",
        run_ctx["run_id"],
        run_ctx["dataset_id"],
        prev.get("mode", "unknown"),
    )

    fn = _try_load_callable("pipeline.build_marts", ("refresh_marts", "build_marts"))
    if fn is not None:
        result = fn(dataset_id=run_ctx["dataset_id"], run_id=run_ctx["run_id"])
        LOGGER.info("[refresh_marts] Completed via pipeline.build_marts | result=%s", result)
        return {"mode": "live", "run_id": run_ctx["run_id"], "status": "SUCCESS", "result": result}

    LOGGER.info(
        "[refresh_marts] [PLACEHOLDER] pipeline.build_marts not installed yet (Task 4). "
        "Pipeline skeleton run_id=%s finished cleanly.",
        run_ctx["run_id"],
    )
    return {"mode": "placeholder", "run_id": run_ctx["run_id"], "status": "SUCCESS"}


# ---------------------------------------------------------------------------
# DAG definition
# ---------------------------------------------------------------------------

default_args: dict[str, Any] = {
    "owner": "cleancart-data-team",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
    "on_retry_callback": _on_retry_callback,
    "on_failure_callback": _on_failure_callback,
}

with DAG(
    dag_id="retail_etl_dag",
    description="CleanCart Analytics end-to-end 6-task retail sales ETL pipeline.",
    default_args=default_args,
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    schedule=DAG_SCHEDULE,
    catchup=False,
    max_active_runs=1,
    tags=["cleancart", "retail", "etl"],
    params={
        "dataset_id": Param(DEFAULT_DATASET_ID, type="string", description="YAML mapping dataset ID"),
        "source_file": Param("", type=["string", "null"], description="Filename inside data/landing/"),
        "run_id": Param("", type=["string", "null"], description="Optional explicit run_id override"),
        "config_path": Param("", type=["string", "null"], description="Optional YAML config path override"),
        "simulate_failure_task": Param(
            "",
            type=["string", "null"],
            description="Task ID to fail intentionally for retry testing (e.g. transform_spark)",
        ),
        "simulate_failure_attempts": Param(
            1,
            type="integer",
            minimum=1,
            description="How many attempts should fail when simulate_failure_task is set (1 = retry succeeds, 99 = FAILED)",
        ),
    },
    doc_md=__doc__,
) as dag:
    # Fail fast on invalid file/schema (no retries)
    check_new_data = PythonOperator(
        task_id="check_new_data",
        python_callable=task_check_new_data,
        retries=0,
    )

    ingest_raw = PythonOperator(
        task_id="ingest_raw",
        python_callable=task_ingest_raw,
        retries=2,
        retry_delay=timedelta(seconds=30),
    )

    transform_spark = PythonOperator(
        task_id="transform_spark",
        python_callable=task_transform_spark,
        retries=2,
        retry_delay=timedelta(seconds=30),
    )

    # Quality gate must fail fast and block warehouse loading (no retries)
    quality_checks = PythonOperator(
        task_id="quality_checks",
        python_callable=task_quality_checks,
        retries=0,
    )

    load_warehouse = PythonOperator(
        task_id="load_warehouse",
        python_callable=task_load_warehouse,
        retries=2,
        retry_delay=timedelta(seconds=30),
    )

    refresh_marts = PythonOperator(
        task_id="refresh_marts",
        python_callable=task_refresh_marts,
        retries=2,
        retry_delay=timedelta(seconds=30),
    )

    (
        check_new_data
        >> ingest_raw
        >> transform_spark
        >> quality_checks
        >> load_warehouse
        >> refresh_marts
    )
