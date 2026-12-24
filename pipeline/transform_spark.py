"""CleanCart Analytics: PySpark cleaning, classification, and enrichment.

Input contract (from Task 2):
    data/raw/<run_id>/raw.parquet
    data/raw/<run_id>/manifest.json
    configs/mappings/<dataset_id>.yaml

Output contract:
    data/processed/<run_id>/kept.parquet
    data/processed/<run_id>/separated.parquet
    data/processed/<run_id>/rejected.parquet
    data/processed/<run_id>/samples.json

Every source row is assigned exactly one classification.  The `separated`
Parquet contains both SEPARATED_RETURN and SEPARATED_FEE rows; the
`classification` column preserves the distinction for downstream tasks.
"""

from __future__ import annotations

import argparse
import json
import logging
from pathlib import Path
from typing import Any

from pipeline.config import load_mapping_config

LOGGER = logging.getLogger("cleancart.transform")

STANDARD_COLUMNS = (
    "invoice_no",
    "stock_code",
    "description",
    "quantity",
    "invoice_date",
    "unit_price",
    "customer_id",
    "country",
)

FEE_CODES = ("POST", "DOT", "M", "BANK CHARGES")
DEFAULT_DESCRIPTION = "UNKNOWN"
GUEST_CUSTOMER = "GUEST"
SAMPLE_SIZE = 5


def _quoted_col(name: str, F: Any) -> Any:
    """Return a safely quoted Spark column reference."""
    return F.col("`" + name.replace("`", "``") + "`")



def _parse_invoice_date(date_column, F):
    """Safely parse invoice dates using multiple supported formats."""

    date_formats = [
        "yyyy-MM-dd HH:mm:ss",
        "yyyy-MM-dd",
        "dd/MM/yyyy HH:mm:ss",
        "dd/MM/yyyy",
        "MM/dd/yyyy HH:mm:ss",
        "MM/dd/yyyy",
        "M/d/yyyy H:mm",
    ]

    parsed_dates = [
        F.try_to_timestamp(date_column, F.lit(date_format))
        for date_format in date_formats
    ]

    return F.coalesce(*parsed_dates)



def _read_manifest(raw_dir: Path) -> dict:
    manifest_path = raw_dir / "manifest.json"
    if not manifest_path.exists():
        raise FileNotFoundError(
            f"Task 2 manifest not found: {manifest_path}. "
            "Expected manifest.json beside raw.parquet."
        )
    with manifest_path.open("r", encoding="utf-8") as file:
        manifest = json.load(file)
    if not isinstance(manifest, dict):
        raise ValueError(f"Invalid manifest format: {manifest_path}")
    return manifest


def _apply_column_mapping(df: Any, config: dict, F: Any) -> Any:
    """Rename mapped source fields and add nulls for unavailable standard fields."""
    source_columns = set(df.columns)
    mapping = config["column_mapping"]

    missing_mapped_sources = sorted(set(mapping.values()) - source_columns)
    if missing_mapped_sources:
        raise ValueError(
            "Raw Parquet does not match its YAML mapping. Missing source "
            f"columns: {missing_mapped_sources}"
        )

    # Rename only fields whose source and target names differ.
    for internal_name, source_name in mapping.items():
        if source_name != internal_name:
            df = df.withColumnRenamed(source_name, internal_name)

    # The YAML explicitly identifies fields that this dataset cannot supply.
    for internal_name in config["unavailable_internal_columns"]:
        if internal_name not in df.columns:
            df = df.withColumn(internal_name, F.lit(None).cast("string"))

    # Defensive check: all eight standard fields must now exist.
    missing_standard = sorted(set(STANDARD_COLUMNS) - set(df.columns))
    if missing_standard:
        raise ValueError(
            "Mapping configuration did not account for standard columns: "
            f"{missing_standard}"
        )
    return df


def _sample_rows(df: Any, condition: Any, columns: list[str]) -> list[dict]:
    """Collect a small, JSON-safe sample without collecting the full dataset."""
    rows = df.filter(condition).select(*columns).limit(SAMPLE_SIZE).collect()
    return [row.asDict(recursive=True) for row in rows]


def transform_dataframe(
    raw_df: Any,
    config: dict,
    *,
    outlier_multiplier: float = 1.5,
) -> tuple[Any, Any, Any, dict]:
    """Transform a raw Spark DataFrame and return kept, separated, rejected, samples.

    Classification precedence:
      1. REJECTED: exact duplicate copy or invalid required transaction fields.
      2. SEPARATED_RETURN: cancellation invoice (invoice number starts with C).
      3. SEPARATED_FEE: known non-product fee code/description.
      4. KEPT: remaining valid sales rows.

    Negative quantities are rejected unless the invoice is a cancellation.
    Missing stock_code is only a rejection when the YAML says that field is
    available/mapped for this dataset.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    if outlier_multiplier <= 0:
        raise ValueError("outlier_multiplier must be greater than zero")

    original_columns = list(raw_df.columns)
    if not original_columns:
        raise ValueError("Raw Parquet has no columns")

    # Add a technical row identifier so duplicate copies can be isolated while
    # retaining exactly one representative of each identical source row.
    df = raw_df.withColumn("_cc_row_id", F.monotonically_increasing_id())
    # Preserve source-side values for the before/after audit samples. These
    # temporary columns are removed from all published Parquet outputs.
    source_snapshot_columns = []
    for index, source_name in enumerate(original_columns):
        snapshot_name = f"_cc_source_{index}"
        df = df.withColumn(snapshot_name, _quoted_col(source_name, F))
        source_snapshot_columns.append(snapshot_name)

    duplicate_window = Window.partitionBy(
        *[_quoted_col(name, F) for name in original_columns]
    ).orderBy(F.col("_cc_row_id"))
    df = df.withColumn(
        "_cc_duplicate_number", F.row_number().over(duplicate_window)
    )
    df = _apply_column_mapping(df, config, F)

    # Standardize data types before applying validation rules.
    df = (
        df.withColumn("invoice_no", F.trim(F.col("invoice_no").cast("string")))
        .withColumn("stock_code", F.trim(F.col("stock_code").cast("string")))
        .withColumn("description", F.trim(F.col("description").cast("string")))
        .withColumn(
            "customer_id",
            F.regexp_replace(F.trim(F.col("customer_id").cast("string")), r"\.0$", ""),
        )
        .withColumn("country", F.trim(F.col("country").cast("string")))
        .withColumn("quantity", F.col("quantity").cast("double"))
        .withColumn("unit_price", F.col("unit_price").cast("double"))
        .withColumn("invoice_date", _parse_invoice_date(F.col("invoice_date"), F))
    )

    mapped_internal = set(config["column_mapping"].keys())
    stock_code_is_available = "stock_code" in mapped_internal

    invoice_missing = F.col("invoice_no").isNull() | (F.col("invoice_no") == "")
    date_missing = F.col("invoice_date").isNull()
    quantity_missing = F.col("quantity").isNull()
    price_missing_or_invalid = (
        F.col("unit_price").isNull() | (F.col("unit_price") <= 0)
    )
    stock_missing = F.lit(False)
    if stock_code_is_available:
        stock_missing = F.col("stock_code").isNull() | (F.col("stock_code") == "")

    is_cancellation = F.upper(F.col("invoice_no")).startswith("C")
    negative_non_cancelled = (F.col("quantity") < 0) & (~is_cancellation)

    # Fee identification checks both code and description because some source
    # datasets encode fee labels in one field or the other.
    fee_values = [value.upper() for value in FEE_CODES]
    code_is_fee = F.upper(F.coalesce(F.col("stock_code"), F.lit(""))).isin(*fee_values)
    description_is_fee = F.upper(
        F.coalesce(F.col("description"), F.lit(""))
    ).isin(*fee_values)
    is_fee = code_is_fee | description_is_fee

    duplicate_copy = F.col("_cc_duplicate_number") > 1
    # First validate structural fields. Return and fee rows are classified
    # before the positive-price rule because those transaction types can have
    # special price/quantity conventions and must remain auditable.
    structural_invalid_reason = (
        F.when(duplicate_copy, F.lit("EXACT_DUPLICATE"))
        .when(invoice_missing, F.lit("MISSING_INVOICE_NO"))
        .when(stock_missing, F.lit("MISSING_STOCK_CODE"))
        .when(date_missing, F.lit("MISSING_OR_INVALID_INVOICE_DATE"))
        .when(quantity_missing, F.lit("MISSING_OR_INVALID_QUANTITY"))
        .when(negative_non_cancelled, F.lit("NEGATIVE_QUANTITY_NON_CANCELLATION"))
    )

    df = df.withColumn("_cc_rejection_reason", structural_invalid_reason)
    df = df.withColumn(
        "classification",
        F.when(F.col("_cc_rejection_reason").isNotNull(), F.lit("REJECTED"))
        .when(is_cancellation, F.lit("SEPARATED_RETURN"))
        .when(is_fee, F.lit("SEPARATED_FEE"))
        .when(price_missing_or_invalid, F.lit("REJECTED"))
        .otherwise(F.lit("KEPT")),
    )
    df = df.withColumn(
        "_cc_rejection_reason",
        F.when(
            (F.col("classification") == "REJECTED") & F.col("_cc_rejection_reason").isNull(),
            F.lit("MISSING_OR_NON_POSITIVE_UNIT_PRICE"),
        ).otherwise(F.col("_cc_rejection_reason")),
    )
    df = df.withColumn(
        "classification_reason",
        F.when(F.col("classification") == "REJECTED", F.col("_cc_rejection_reason"))
        .when(F.col("classification") == "SEPARATED_RETURN", F.lit("CANCELLATION_INVOICE"))
        .when(F.col("classification") == "SEPARATED_FEE", F.lit("NON_PRODUCT_FEE"))
        .otherwise(F.lit("VALID_SALE")),
    )

    # Capture source-side samples before applying enrichment.
    sample_columns_before = source_snapshot_columns
    samples: dict[str, dict[str, list[dict]]] = {}
    rule_conditions = {
        "exact_duplicates": duplicate_copy,
        "missing_invoice_no": invoice_missing,
        "missing_stock_code": stock_missing,
        "missing_or_invalid_date": date_missing,
        "missing_or_non_positive_price": price_missing_or_invalid,
        "negative_quantity_non_cancellation": negative_non_cancelled,
        "returns": is_cancellation & (F.col("classification") == "SEPARATED_RETURN"),
        "fees": is_fee & (F.col("classification") == "SEPARATED_FEE"),
    }
    for rule_name, condition in rule_conditions.items():
        before = _sample_rows(df, condition, sample_columns_before)
        after = _sample_rows(
            df,
            condition,
            [c for c in ("invoice_no", "stock_code", "description", "quantity",
                         "invoice_date", "unit_price", "classification",
                         "classification_reason") if c in df.columns],
        )
        samples[rule_name] = {"before": before, "after": after}

    # Enrich only valid sales rows. Missing customer IDs are treated as GUEST;
    # missing descriptions receive an explicit placeholder.
    kept_candidates = df.filter(F.col("classification") == "KEPT")
    missing_customer = F.col("customer_id").isNull() | (F.col("customer_id") == "")
    missing_description = F.col("description").isNull() | (F.col("description") == "")

    samples["missing_customer_id"] = {
        "before": _sample_rows(kept_candidates, missing_customer, sample_columns_before),
        "after": [],
    }
    samples["missing_description"] = {
        "before": _sample_rows(kept_candidates, missing_description, sample_columns_before),
        "after": [],
    }

    kept_candidates = (
        kept_candidates
        .withColumn("customer_id", F.when(missing_customer, F.lit(GUEST_CUSTOMER)).otherwise(F.col("customer_id")))
        .withColumn("description", F.when(missing_description, F.lit(DEFAULT_DESCRIPTION)).otherwise(F.col("description")))
        .withColumn("line_revenue", F.col("quantity") * F.col("unit_price"))
        .withColumn("invoice_year", F.year("invoice_date"))
        .withColumn("invoice_month", F.month("invoice_date"))
        .withColumn("invoice_day", F.dayofmonth("invoice_date"))
        .withColumn("invoice_hour", F.hour("invoice_date"))
        .withColumn("day_of_week", F.date_format("invoice_date", "EEEE"))
        .withColumn("is_return", F.lit(False))
    )

    # Flag unusually large order quantities with both IQR and Z-score.
    # Outliers are flagged for review; they are never automatically removed.
    quantiles = kept_candidates.approxQuantile("quantity", [0.25, 0.75], 0.01)
    if len(quantiles) == 2:
        q1, q3 = quantiles
        quantity_iqr = float(q3 - q1)
        iqr_upper_fence = float(q3 + outlier_multiplier * quantity_iqr)
    else:
        quantity_iqr = 0.0
        iqr_upper_fence = float("inf")

    quantity_stats = kept_candidates.select(
        F.avg("quantity").alias("mean_quantity"),
        F.stddev_pop("quantity").alias("std_quantity"),
    ).first()
    mean_quantity = float(quantity_stats["mean_quantity"] or 0.0)
    std_quantity = float(quantity_stats["std_quantity"] or 0.0)
    zscore_threshold = 3.0

    kept_candidates = (
        kept_candidates
        .withColumn("quantity_z_score",
                    F.when(F.lit(std_quantity) > 0,
                           (F.col("quantity") - F.lit(mean_quantity)) / F.lit(std_quantity))
                     .otherwise(F.lit(0.0)))
        .withColumn("is_iqr_outlier", F.col("quantity") > F.lit(iqr_upper_fence))
        .withColumn("is_zscore_outlier", F.abs(F.col("quantity_z_score")) > F.lit(zscore_threshold))
        .withColumn("is_outlier", F.col("is_iqr_outlier") | F.col("is_zscore_outlier"))
    )
    samples["missing_customer_id"]["after"] = _sample_rows(
        kept_candidates, F.col("customer_id") == GUEST_CUSTOMER,
        ["invoice_no", "customer_id", "description", "line_revenue", "classification"],
    )
    samples["missing_description"]["after"] = _sample_rows(
        kept_candidates, F.col("description") == DEFAULT_DESCRIPTION,
        ["invoice_no", "customer_id", "description", "line_revenue", "classification"],
    )
    samples["large_quantity_outliers"] = {
        "before": _sample_rows(
            kept_candidates, F.col("is_outlier"),
            ["invoice_no", "stock_code", "description", "quantity", "quantity_z_score", "is_iqr_outlier", "is_zscore_outlier"],
        ),
        "after": _sample_rows(
            kept_candidates, F.col("is_outlier"),
            ["invoice_no", "quantity", "quantity_z_score", "is_outlier", "classification"],
        ),
        "method": "IQR and Z-score on quantity",
        "iqr_multiplier": outlier_multiplier,
        "iqr_upper_fence": iqr_upper_fence,
        "zscore_threshold": zscore_threshold,
    }

    # Enrich kept sales and separated return/fee records; rejected rows retain
    # standardized source values plus a clear rejection reason.
    enriched_columns = [
        "customer_id", "description", "line_revenue", "invoice_year",
        "invoice_month", "invoice_day", "invoice_hour", "day_of_week",
        "is_return", "quantity_z_score", "is_iqr_outlier", "is_zscore_outlier", "is_outlier",
    ]
    enriched_kept = kept_candidates
    temporary_columns = [
        "_cc_row_id", "_cc_duplicate_number", "_cc_rejection_reason",
        *source_snapshot_columns,
    ]
    kept = enriched_kept.drop(*temporary_columns)

    separated = (
        df.filter(F.col("classification").isin("SEPARATED_RETURN", "SEPARATED_FEE"))
        .withColumn("customer_id", F.when(missing_customer, F.lit(GUEST_CUSTOMER)).otherwise(F.col("customer_id")))
        .withColumn("description", F.when(missing_description, F.lit(DEFAULT_DESCRIPTION)).otherwise(F.col("description")))
        .withColumn("line_revenue", F.col("quantity") * F.col("unit_price"))
        .withColumn("invoice_year", F.year("invoice_date"))
        .withColumn("invoice_month", F.month("invoice_date"))
        .withColumn("invoice_day", F.dayofmonth("invoice_date"))
        .withColumn("invoice_hour", F.hour("invoice_date"))
        .withColumn("day_of_week", F.date_format("invoice_date", "EEEE"))
        .withColumn("is_return", F.col("classification") == "SEPARATED_RETURN")
        .withColumn("quantity_z_score", F.lit(None).cast("double"))
        .withColumn("is_iqr_outlier", F.lit(False))
        .withColumn("is_zscore_outlier", F.lit(False))
        .withColumn("is_outlier", F.lit(False))
        .drop(*temporary_columns)
    )
    rejected = (
        df.filter(F.col("classification") == "REJECTED")
        .drop("_cc_row_id", "_cc_duplicate_number", *source_snapshot_columns)
        .withColumnRenamed("_cc_rejection_reason", "rejection_reason")
    )

    # Store explicit before/after sample counts and transformation parameters.
    samples["metadata"] = {
        "outlier_method": "IQR and Z-score on quantity",
        "iqr_multiplier": outlier_multiplier,
        "iqr_upper_fence": iqr_upper_fence,
        "zscore_threshold": zscore_threshold,
        "quantity_mean": mean_quantity,
        "quantity_stddev_pop": std_quantity,
        "missing_description_replacement": DEFAULT_DESCRIPTION,
        "missing_customer_replacement": GUEST_CUSTOMER,
        "fee_codes": list(FEE_CODES),
    }
    return kept, separated, rejected, samples


def run_transformation(
    *,
    run_id: str,
    dataset_id: str | None = None,
    project_root: str | Path = ".",
    outlier_multiplier: float = 1.5,
) -> dict:
    """Run Task 3 for one Task 2 ingestion run."""
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    root = Path(project_root).resolve()
    raw_dir = root / "data" / "raw" / run_id
    input_path = raw_dir / "raw.parquet"
    if not input_path.exists():
        raise FileNotFoundError(f"Task 2 raw Parquet not found: {input_path}")

    manifest = _read_manifest(raw_dir)
    resolved_dataset_id = dataset_id or manifest.get("dataset_id")
    if not resolved_dataset_id:
        raise ValueError("dataset_id is missing; provide --dataset-id or manifest.dataset_id")

    config_path = root / "configs" / "mappings" / f"{resolved_dataset_id}.yaml"
    config = load_mapping_config(config_path)
    if config["dataset_id"] != resolved_dataset_id:
        raise ValueError(
            f"Dataset ID mismatch: requested {resolved_dataset_id}, "
            f"but mapping contains {config['dataset_id']}"
        )

    spark = (
        SparkSession.builder
        .appName(f"CleanCart-Transform-{run_id}")
        .master("local[*]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        raw_df = spark.read.parquet(str(input_path))
        raw_count = raw_df.count()
        expected_count = manifest.get("row_count")
        if expected_count is not None and int(expected_count) != raw_count:
            raise ValueError(
                f"Raw row count differs from Task 2 manifest: "
                f"Parquet={raw_count}, manifest={expected_count}"
            )

        kept, separated, rejected, samples = transform_dataframe(
            raw_df, config, outlier_multiplier=outlier_multiplier
        )
        kept_count = kept.count()
        separated_count = separated.count()
        rejected_count = rejected.count()
        return_count = separated.filter(F.col("classification") == "SEPARATED_RETURN").count()
        fee_count = separated.filter(F.col("classification") == "SEPARATED_FEE").count()

        accounted_count = kept_count + separated_count + rejected_count
        if raw_count != accounted_count:
            raise RuntimeError(
                "Row reconciliation failed: "
                f"raw={raw_count}, kept={kept_count}, separated={separated_count}, "
                f"rejected={rejected_count}"
            )
        if separated_count != return_count + fee_count:
            raise RuntimeError("Separated row classification reconciliation failed")

        output_dir = root / "data" / "processed" / run_id
        output_dir.mkdir(parents=True, exist_ok=True)
        kept.write.mode("overwrite").parquet(str(output_dir / "kept.parquet"))
        separated.write.mode("overwrite").parquet(str(output_dir / "separated.parquet"))
        rejected.write.mode("overwrite").parquet(str(output_dir / "rejected.parquet"))

        sample_path = output_dir / "samples.json"
        with sample_path.open("w", encoding="utf-8") as file:
            json.dump(samples, file, indent=2, ensure_ascii=False, default=str)

        summary = {
            "run_id": run_id,
            "dataset_id": resolved_dataset_id,
            "raw_rows": raw_count,
            "kept_rows": kept_count,
            "separated_rows": separated_count,
            "separated_return_rows": return_count,
            "separated_fee_rows": fee_count,
            "rejected_rows": rejected_count,
            "reconciliation_passed": raw_count == accounted_count,
            "output_directory": str(output_dir),
            "samples_file": str(sample_path),
        }
        LOGGER.info("Task 3 completed: %s", summary)
        return summary
    finally:
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(
        description="CleanCart Analytics PySpark transformation (Task 3)"
    )
    parser.add_argument("--run-id", required=True, help="Task 2 ingestion run ID")
    parser.add_argument("--dataset-id", help="Dataset ID; inferred from manifest.json if omitted")
    parser.add_argument("--project-root", default=".", help="CleanCart project root")
    parser.add_argument(
        "--outlier-multiplier", type=float, default=1.5,
        help="IQR upper-fence multiplier (default: 1.5)",
    )
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    result = run_transformation(
        run_id=args.run_id,
        dataset_id=args.dataset_id,
        project_root=args.project_root,
        outlier_multiplier=args.outlier_multiplier,
    )
    print(json.dumps(result, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
