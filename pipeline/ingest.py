
import hashlib
import json
import shutil
import uuid

from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from pipeline.config import (
    load_mapping_config,
    validate_source_columns,
    SchemaValidationError,
)


def calculate_sha256(file_path: str | Path) -> str:
    """Calculate the SHA-256 checksum of a file."""
    sha256 = hashlib.sha256()

    with Path(file_path).open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            sha256.update(chunk)

    return sha256.hexdigest()


def read_source_file(file_path: Path, config: dict) -> pd.DataFrame:
    """Read CSV or Excel files using the configured encoding."""

    file_format = file_path.suffix.lower().lstrip(".")

    if file_format not in config["supported_formats"]:
        raise ValueError(
            f"Unsupported file format: .{file_format}. "
            f"Supported formats: {config['supported_formats']}"
        )

    if file_format == "csv":
        encoding = config.get("encoding", "utf-8")

        try:
            return pd.read_csv(file_path, encoding=encoding)
        except UnicodeDecodeError as error:
            raise ValueError(
                f"Unable to decode CSV using {encoding} encoding."
            ) from error

    if file_format in {"xlsx", "xls"}:
        return pd.read_excel(file_path)

    raise ValueError(f"Unsupported file format: {file_format}")


def ingest_file(
    file_path: str | Path,
    config_path: str | Path,
    output_root: str | Path = "data/raw",
    run_id: str | None = None,
) -> dict:
    """
    Ingest a CSV or Excel file.

    Steps:
    1. Load dataset configuration.
    2. Validate file format.
    3. Calculate SHA-256.
    4. Read and validate source columns.
    5. Archive the original file unchanged.
    6. Convert source data to Parquet.
    7. Generate manifest.json.
    """

    source_path = Path(file_path)

    if not source_path.is_file():
        raise FileNotFoundError(
            f"Source file not found: {source_path}"
        )

    config = load_mapping_config(config_path)

    if not run_id:
        timestamp = datetime.now(timezone.utc).strftime(
            "%Y%m%dT%H%M%SZ"
        )
        run_id = f"{config['dataset_id']}_{timestamp}_{uuid.uuid4().hex[:8]}"

    output_dir = Path(output_root) / run_id

    if output_dir.exists():
        raise FileExistsError(
            f"Run directory already exists: {output_dir}"
        )

    # Calculate checksum of the original file.
    checksum = calculate_sha256(source_path)

    # Read source data without modifying its columns.
    dataframe = read_source_file(source_path, config)

    if dataframe.empty:
        raise ValueError("The uploaded dataset contains no data rows.")

    # Validate required source columns.
    validate_source_columns(
        actual_columns=list(dataframe.columns),
        config=config,
    )

    # Create output directory.
    output_dir.mkdir(parents=True, exist_ok=False)

    try:
        # Preserve original uploaded file unchanged.
        original_path = output_dir / source_path.name
        shutil.copy2(source_path, original_path)

        # Verify archived file matches the original.
        archived_checksum = calculate_sha256(original_path)

        if checksum != archived_checksum:
            raise IOError(
                "SHA-256 mismatch: archived file differs from original."
            )

        # Save source data without applying column mappings.
        parquet_path = output_dir / "raw.parquet"
        dataframe.to_parquet(
            parquet_path,
            engine="pyarrow",
            index=False,
        )

        # Generate ingestion manifest.
        manifest = {
            "run_id": run_id,
            "dataset_id": config["dataset_id"],
            "dataset_name": config["dataset_name"],
            "source_filename": source_path.name,
            "source_format": source_path.suffix.lower().lstrip("."),
            "source_encoding": config.get("encoding", "not_applicable"),
            "sha256": checksum,
            "row_count": int(len(dataframe)),
            "column_count": int(len(dataframe.columns)),
            "source_columns": dataframe.columns.tolist(),
            "ingested_at": datetime.now(timezone.utc).isoformat(),
            "processing_status": "SUCCESS",
            "original_file": source_path.name,
            "parquet_file": "raw.parquet",
        }

        manifest_path = output_dir / "manifest.json"

        with manifest_path.open("w", encoding="utf-8") as file:
            json.dump(
                manifest,
                file,
                indent=4,
                ensure_ascii=False,
            )

        return {
            "run_id": run_id,
            "dataset_id": config["dataset_id"],
            "row_count": len(dataframe),
            "sha256": checksum,
            "output_directory": str(output_dir),
            "original_file": str(original_path),
            "parquet_file": str(parquet_path),
            "manifest_file": str(manifest_path),
            "status": "SUCCESS",
        }

    except Exception:
        # Remove incomplete output if ingestion fails.
        shutil.rmtree(output_dir, ignore_errors=True)
        raise
