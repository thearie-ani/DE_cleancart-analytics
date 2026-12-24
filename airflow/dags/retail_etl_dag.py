
"""CleanCart Analytics - 6-Task Apache Airflow ETL DAG.

Pipeline:
    check_new_data
        -> ingest_raw
        -> transform_spark
        -> quality_checks
        -> load_warehouse
        -> refresh_marts

Uses the real pipeline modules. No placeholder tasks.
"""

from __future__ import annotations

import logging
import os
import re

from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, Param


LOGGER = logging.getLogger("cleancart.airflow.retail_etl_dag")


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

DATA_DIR = Path(os.getenv("DATA_DIR", "/opt/cleancart/data"))
CONFIGS_DIR = Path(os.getenv("CONFIGS_DIR", "/opt/cleancart/configs"))
WAREHOUSE_DIR = Path(os.getenv("WAREHOUSE_DIR", "/opt/cleancart/warehouse"))

DEFAULT_DATASET_ID = "uci_online_retail"

_ENV_SCHEDULE = os.getenv("AIRFLOW_DAG_SCHEDULE", "").strip()
DAG_SCHEDULE = _ENV_SCHEDULE if _ENV_SCHEDULE else None


# ---------------------------------------------------------------------------
# Helper functions
# ---------------------------------------------------------------------------

def _sanitize_run_id(value: str) -> str:
    """Make run ID safe for file paths and Spark."""
    cleaned = re.sub(
        r"[^A-Za-z0-9._-]+",
        "_",
        value.strip(),
    )

    return cleaned.strip("_") or datetime.now(
        timezone.utc
    ).strftime("run_%Y%m%dT%H%M%SZ")


def _get_run_context(context: dict[str, Any]) -> dict[str, Any]:
    """Read parameters from Airflow dag_run.conf."""

    dag_run = context.get("dag_run")
    conf = dict(getattr(dag_run, "conf", None) or {})

    airflow_run_id = str(
        getattr(dag_run, "run_id", None)
        or context.get("run_id", "manual_run")
    )

    dataset_id = str(
        conf.get("dataset_id") or DEFAULT_DATASET_ID
    ).strip()

    raw_run_id = str(
        conf.get("run_id") or airflow_run_id
    )

    run_id = _sanitize_run_id(raw_run_id)

    source_file = conf.get("source_file")

    config_path = (
        conf.get("config_path")
        or str(
            CONFIGS_DIR
            / "mappings"
            / f"{dataset_id}.yaml"
        )
    )

    return {
        "airflow_run_id": airflow_run_id,
        "run_id": run_id,
        "dataset_id": dataset_id,
        "source_file": (
            str(source_file).strip()
            if source_file
            else None
        ),
        "config_path": str(config_path),
        "landing_dir": str(DATA_DIR / "landing"),
        "raw_dir": str(DATA_DIR / "raw" / run_id),
        "processed_dir": str(DATA_DIR / "processed" / run_id),
        "warehouse_dir": str(WAREHOUSE_DIR),
        "simulate_failure_task": str(
            conf.get("simulate_failure_task") or ""
        ).strip(),
        "simulate_failure_attempts": int(
            conf.get("simulate_failure_attempts") or 1
        ),
    }


def _resolve_source_path(run_ctx: dict[str, Any]) -> Path:
    """Resolve source file relative to the shared data directory."""

    source_value = run_ctx.get("source_file")

    if not source_value:
        raise ValueError(
            "No source_file provided. Upload a file before triggering the DAG."
        )

    source = Path(source_value)

    if source.is_absolute():
        return source

    if source.parts and source.parts[0] == "landing":
        return DATA_DIR / source

    return DATA_DIR / "landing" / source


def _maybe_simulate_failure(
    task_id: str,
    context: dict[str, Any],
) -> None:
    """Intentionally fail selected task attempts for retry demonstrations."""

    run_ctx = _get_run_context(context)

    target = run_ctx["simulate_failure_task"]
    max_attempts = run_ctx["simulate_failure_attempts"]

    ti = context.get("ti")

    try_number = int(
        getattr(ti, "try_number", 1) or 1
    )

    if target == task_id and try_number <= max_attempts:
        message = (
            f"[SIMULATED FAILURE] task={task_id}, "
            f"run_id={run_ctx['run_id']}, "
            f"attempt={try_number}/{max_attempts}"
        )

        LOGGER.error(message)
        raise RuntimeError(message)


def _on_retry_callback(context: dict[str, Any]) -> None:
    """Log task retry information."""

    ti = context.get("ti")

    LOGGER.warning(
        "[TASK RETRY] dag=%s task=%s run_id=%s try=%s/%s error=%r",
        getattr(ti, "dag_id", "unknown"),
        getattr(ti, "task_id", "unknown"),
        getattr(ti, "run_id", "unknown"),
        getattr(ti, "try_number", "?"),
        getattr(ti, "max_tries", "?"),
        context.get("exception"),
    )


def _on_failure_callback(context: dict[str, Any]) -> None:
    """Log task failure information."""

    ti = context.get("ti")

    LOGGER.error(
        "[TASK FAILED] dag=%s task=%s run_id=%s try=%s/%s error=%r",
        getattr(ti, "dag_id", "unknown"),
        getattr(ti, "task_id", "unknown"),
        getattr(ti, "run_id", "unknown"),
        getattr(ti, "try_number", "?"),
        getattr(ti, "max_tries", "?"),
        context.get("exception"),
    )


# ---------------------------------------------------------------------------
# TASK 1 - Check new data
# ---------------------------------------------------------------------------

def task_check_new_data(**context: Any) -> dict[str, Any]:
    """Validate uploaded file and required source columns."""

    import pandas as pd

    from pipeline.config import (
        load_mapping_config,
        validate_source_columns,
    )

    _maybe_simulate_failure("check_new_data", context)

    run_ctx = _get_run_context(context)
    source_path = _resolve_source_path(run_ctx)

    if not source_path.is_file():
        raise FileNotFoundError(
            f"Source file does not exist: {source_path}"
        )

    config = load_mapping_config(
        run_ctx["config_path"]
    )

    file_format = source_path.suffix.lower().lstrip(".")

    supported_formats = config["supported_formats"]

    if file_format not in supported_formats:
        raise ValueError(
            f"Unsupported file format: {file_format}. "
            f"Supported formats: {supported_formats}"
        )

    if file_format == "csv":
        header = pd.read_csv(
            source_path,
            encoding=config.get("encoding", "utf-8"),
            nrows=0,
        )
    else:
        header = pd.read_excel(
            source_path,
            nrows=0,
        )

    validate_source_columns(
        actual_columns=list(header.columns),
        config=config,
    )

    LOGGER.info(
        "[check_new_data] Validation passed: %s",
        source_path,
    )

    return {
        "mode": "live",
        "run_id": run_ctx["run_id"],
        "source_path": str(source_path),
        "columns": len(header.columns),
    }


# ---------------------------------------------------------------------------
# TASK 2 - Ingest raw data
# ---------------------------------------------------------------------------

def task_ingest_raw(**context: Any) -> dict[str, Any]:
    """Calculate SHA-256, archive source and create raw Parquet."""

    from pipeline.ingest import ingest_file
    from pipeline.quality import start_run

    _maybe_simulate_failure("ingest_raw", context)

    run_ctx = _get_run_context(context)
    source_path = _resolve_source_path(run_ctx)

    if not source_path.is_file():
        raise FileNotFoundError(
            f"Source file does not exist: {source_path}"
        )

    previous = context["ti"].xcom_pull(
        task_ids="check_new_data"
    ) or {}

    if previous.get("mode") != "live":
        raise RuntimeError(
            "File validation did not complete successfully."
        )

    result = ingest_file(
        file_path=source_path,
        config_path=run_ctx["config_path"],
        output_root=str(DATA_DIR / "raw"),
        run_id=run_ctx["run_id"],
    )

    start_run(
        run_id=run_ctx["run_id"],
        dataset_id=run_ctx["dataset_id"],
        source_filename=source_path.name,
        file_sha256=result["sha256"],
        airflow_dag_run_id=run_ctx["airflow_run_id"],
    )

    LOGGER.info(
        "[ingest_raw] Ingestion completed: %s",
        result,
    )

    return {
        "mode": "live",
        "run_id": run_ctx["run_id"],
        "result": result,
    }


# ---------------------------------------------------------------------------
# TASK 3 - Spark transformation
# ---------------------------------------------------------------------------

def task_transform_spark(**context: Any) -> dict[str, Any]:
    """Clean, transform and classify records using Spark."""

    from pipeline.transform_spark import run_transformation

    _maybe_simulate_failure("transform_spark", context)

    run_ctx = _get_run_context(context)

    previous = context["ti"].xcom_pull(
        task_ids="ingest_raw"
    ) or {}

    if previous.get("mode") != "live":
        raise RuntimeError(
            "Raw ingestion did not complete successfully."
        )

    result = run_transformation(
        run_id=run_ctx["run_id"],
        dataset_id=run_ctx["dataset_id"],
        project_root="/opt/cleancart",
    )

    if not result.get("reconciliation_passed"):
        raise RuntimeError(
            "Spark row reconciliation failed. "
            "Raw rows do not match processed output rows."
        )

    LOGGER.info(
        "[transform_spark] Transformation completed: %s",
        result,
    )

    return {
        "mode": "live",
        "run_id": run_ctx["run_id"],
        "processed_dir": run_ctx["processed_dir"],
        "result": result,
    }


# ---------------------------------------------------------------------------
# TASK 4 - Quality checks
# ---------------------------------------------------------------------------

def task_quality_checks(**context: Any) -> dict[str, Any]:
    """Check row accounting and nulls before warehouse loading."""

    import pandas as pd

    from pipeline.config import load_mapping_config
    from pipeline.quality import run_quality_checks

    _maybe_simulate_failure("quality_checks", context)

    run_ctx = _get_run_context(context)

    mapping_config = load_mapping_config(
        run_ctx["config_path"]
    )

    previous = context["ti"].xcom_pull(
        task_ids="transform_spark"
    ) or {}

    if previous.get("mode") != "live":
        raise RuntimeError(
            "Real Spark transformation result is missing."
        )

    summary = previous["result"]

    processed_dir = Path(run_ctx["processed_dir"])
    kept_path = processed_dir / "kept.parquet"

    if not kept_path.is_dir():
        raise FileNotFoundError(
            f"Kept Parquet file not found: {kept_path}"
        )

    kept_df = pd.read_parquet(kept_path)

    flagged_outliers = 0

    if "is_outlier" in kept_df.columns:
        flagged_outliers = int(
            kept_df["is_outlier"]
            .fillna(False)
            .astype(bool)
            .sum()
        )

    counts = {
        "raw_rows": int(summary["raw_rows"]),
        "kept_rows": int(summary["kept_rows"]),
        "separated_returns": int(
            summary["separated_return_rows"]
        ),
        "separated_fees": int(
            summary["separated_fee_rows"]
        ),
        "rejected_rows": int(summary["rejected_rows"]),
        "flagged_outliers": flagged_outliers,
    }

    passed = run_quality_checks(
        run_id=run_ctx["run_id"],
        counts=counts,
        kept_df=kept_df,
        raise_on_fail=True,
        unavailable_columns=mapping_config[
            "unavailable_internal_columns"
        ],
    )

    if not passed:
        raise RuntimeError(
            "Quality checks failed. Warehouse loading is blocked."
        )

    LOGGER.info(
        "[quality_checks] All checks passed: %s",
        counts,
    )

    return {
        "mode": "live",
        "run_id": run_ctx["run_id"],
        "passed": True,
        "counts": counts,
    }


# ---------------------------------------------------------------------------
# TASK 5 - Load data warehouse
# ---------------------------------------------------------------------------

def task_load_warehouse(**context: Any) -> dict[str, Any]:
    """Load dimensions, fact tables and audit records."""

    from pipeline.config import load_mapping_config
    from pipeline.load_warehouse import load_warehouse

    _maybe_simulate_failure("load_warehouse", context)

    run_ctx = _get_run_context(context)

    mapping_config = load_mapping_config(
        run_ctx["config_path"]
    )

    previous = context["ti"].xcom_pull(
        task_ids="quality_checks"
    ) or {}

    if previous.get("passed") is not True:
        raise RuntimeError(
            "Quality gate did not pass. Warehouse loading blocked."
        )

    processed_dir = Path(run_ctx["processed_dir"])

    kept_path = processed_dir / "kept.parquet"
    separated_path = processed_dir / "separated.parquet"
    rejected_path = processed_dir / "rejected.parquet"

    for path in (
        kept_path,
        separated_path,
        rejected_path,
    ):
        if not path.is_dir():
            raise FileNotFoundError(
                f"Expected Spark output file not found: {path}"
            )

    result = load_warehouse(
        run_id=run_ctx["run_id"],
        dataset_id=run_ctx["dataset_id"],
        kept_path=str(kept_path),
        separated_path=str(separated_path),
        rejected_path=str(rejected_path),
        unavailable_internal_columns=mapping_config[
            "unavailable_internal_columns"
        ],
    )

    LOGGER.info(
        "[load_warehouse] Warehouse loading completed: %s",
        result,
    )

    return {
        "mode": "live",
        "run_id": run_ctx["run_id"],
        "result": result,
    }


# ---------------------------------------------------------------------------
# TASK 6 - Refresh data marts
# ---------------------------------------------------------------------------

def task_refresh_marts(**context: Any) -> dict[str, Any]:
    """Verify data marts and mark ETL run as SUCCESS."""

    from pipeline.build_marts import refresh_marts

    _maybe_simulate_failure("refresh_marts", context)

    run_ctx = _get_run_context(context)

    previous = context["ti"].xcom_pull(
        task_ids="load_warehouse"
    ) or {}

    if previous.get("mode") != "live":
        raise RuntimeError(
            "Warehouse loading did not complete successfully."
        )

    result = refresh_marts(
        run_id=run_ctx["run_id"]
    )

    LOGGER.info(
        "[refresh_marts] Pipeline completed successfully: %s",
        result,
    )

    return {
        "mode": "live",
        "run_id": run_ctx["run_id"],
        "status": "SUCCESS",
        "result": result,
    }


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
    description="CleanCart Analytics end-to-end retail sales ETL pipeline.",
    default_args=default_args,
    start_date=datetime(
        2026, 12, 1, tzinfo=timezone.utc
    ),
    schedule=DAG_SCHEDULE,
    catchup=False,
    max_active_runs=1,
    tags=["cleancart", "retail", "etl"],
    params={
        "dataset_id": Param(
            DEFAULT_DATASET_ID,
            type="string",
            description="YAML mapping dataset ID",
        ),
        "source_file": Param(
            "",
            type=["string", "null"],
            description="Uploaded file path inside data/landing/",
        ),
        "run_id": Param(
            "",
            type=["string", "null"],
            description="Optional run ID override",
        ),
        "config_path": Param(
            "",
            type=["string", "null"],
            description="Optional YAML mapping config path",
        ),
        "simulate_failure_task": Param(
            "",
            type=["string", "null"],
            description="Task ID to fail intentionally for retry testing",
        ),
        "simulate_failure_attempts": Param(
            1,
            type="integer",
            minimum=1,
            description="Number of attempts to fail intentionally",
        ),
    },
    doc_md=__doc__,
) as dag:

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
