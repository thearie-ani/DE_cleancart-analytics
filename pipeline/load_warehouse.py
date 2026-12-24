
"""Idempotent warehouse loader (Rules 8, 9, 10, 11, 13)."""

import io
import json

import pandas as pd
from psycopg2.extras import execute_values

from pipeline.auth import db
from pipeline.quality import (
    QualityGateError,
    ReconciliationError,
    compare_warehouse,
    mark_failed,
    save_reconciliation,
)


STG_COLS = [
    "invoice_no",
    "stock_code",
    "description",
    "quantity",
    "unit_price",
    "invoice_ts",
    "customer_id",
    "is_guest",
    "country",
    "line_revenue",
    "is_outlier",
]


def _clean_customer_id(series):
    """Normalize customer IDs and convert guest values to missing."""
    s = series.astype("string").str.strip()
    s = s.str.replace(r"\.0$", "", regex=True)

    return s.mask(
        s.str.upper().isin(["", "GUEST", "NAN", "NONE"])
    )


def prepare_kept(df, unavailable_internal_columns=None):
    """
    Prepare Spark kept data for the warehouse staging table.

    If stock_code is unavailable, create category-level product IDs
    from the description column instead of using fake SKU values.
    """
    unavailable = set(unavailable_internal_columns or [])

    out = pd.DataFrame(index=df.index)

    # Invoice number
    if "invoice_no" not in df.columns:
        raise ValueError("Required invoice_no column is missing.")

    out["invoice_no"] = df["invoice_no"].astype(str)

    # Product description/category
    desc = (
        df["description"]
        if "description" in df.columns
        else pd.Series("Unknown Product", index=df.index)
    )

    out["description"] = (
        desc.fillna("Unknown Product")
        .astype(str)
        .str.strip()
    )

    # Product identifier
    if "stock_code" in unavailable:
        category = (
            out["description"]
            .astype("string")
            .str.upper()
            .str.replace(r"[^A-Z0-9]+", "_", regex=True)
            .str.strip("_")
            .fillna("UNKNOWN")
        )

        out["stock_code"] = "CATEGORY_" + category.astype(str)

    else:
        if "stock_code" not in df.columns:
            raise ValueError(
                "Required stock_code column is missing."
            )

        out["stock_code"] = (
            df["stock_code"]
            .astype("string")
            .str.strip()
        )

        if out["stock_code"].isna().any():
            raise ValueError(
                "stock_code contains missing values."
            )

    # Quantity
    if "quantity" not in df.columns:
        raise ValueError("Required quantity column is missing.")

    out["quantity"] = df["quantity"].astype(int)

    # Unit price
    if "unit_price" not in df.columns:
        raise ValueError("Required unit_price column is missing.")

    out["unit_price"] = df["unit_price"].astype(float)

    # Transaction date
    date_col = next(
        (
            c
            for c in ("invoice_ts", "invoice_date")
            if c in df.columns
        ),
        None,
    )

    if date_col is None:
        raise ValueError(
            "kept.parquet needs an 'invoice_date' or 'invoice_ts' column."
        )

    out["invoice_ts"] = pd.to_datetime(df[date_col])

    # Customer
    cust = (
        _clean_customer_id(df["customer_id"])
        if "customer_id" in df.columns
        else pd.Series(
            pd.NA,
            index=df.index,
            dtype="string",
        )
    )

    out["customer_id"] = cust
    out["is_guest"] = cust.isna()

    # Country
    country = (
        df["country"]
        if "country" in df.columns
        else pd.Series("Unknown", index=df.index)
    )

    out["country"] = (
        country.fillna("Unknown")
        .astype(str)
        .str.strip()
        .replace("", "Unknown")
    )

    # Revenue
    if "line_revenue" in df.columns:
        out["line_revenue"] = (
            df["line_revenue"]
            .astype(float)
            .round(2)
        )
    else:
        out["line_revenue"] = (
            out["quantity"] * out["unit_price"]
        ).round(2)

    # Outlier flag
    if "is_outlier" in df.columns:
        out["is_outlier"] = (
            df["is_outlier"]
            .fillna(False)
            .astype(bool)
        )
    else:
        out["is_outlier"] = False

    return out[STG_COLS]


def _records(df):
    """Convert DataFrame rows into database-friendly dictionaries."""
    df = df.astype(object).where(df.notna(), None)
    return df.to_dict("records")


def _load_rejected(cur, run_id, df):
    """Insert rejected records into the audit table."""
    col = next(
        (
            c
            for c in ("rejection_reason", "reason")
            if c in df.columns
        ),
        None,
    )

    rows = [
        (
            run_id,
            (r.get(col) if col else None) or "UNKNOWN",
            json.dumps(r, default=str),
        )
        for r in _records(df)
    ]

    if rows:
        execute_values(
            cur,
            """
            INSERT INTO audit.rejected_rows
                (run_id, rejection_reason, payload)
            VALUES %s
            """,
            rows,
        )


def _load_separated(cur, run_id, df):
    """Insert separated returns and fees into the audit table."""
    rows = []

    for r in _records(df):
        kind = str(
            r.get("record_type") or ""
        ).strip().upper()

        if not kind:
            classification = str(
                r.get("classification") or ""
            ).strip().upper()

            kind = {
                "SEPARATED_RETURN": "RETURN",
                "SEPARATED_FEE": "FEE",
            }.get(classification, "")

        if kind not in ("RETURN", "FEE"):
            raise ValueError(
                f"Invalid separated record: "
                f"record_type={r.get('record_type')}, "
                f"classification={r.get('classification')}"
            )

        rows.append(
            (
                run_id,
                kind,
                json.dumps(r, default=str),
            )
        )

    if rows:
        execute_values(
            cur,
            """
            INSERT INTO audit.separated_records
                (run_id, record_type, payload)
            VALUES %s
            """,
            rows,
        )


def _load_once(
    run_id,
    dataset_id,
    kept,
    separated,
    rejected,
):
    """Load one run in a single transaction."""

    with db() as cur:

        # Rule 11: quality gate
        cur.execute(
            "SELECT 1 FROM audit.etl_runs WHERE run_id = %s",
            (run_id,),
        )

        if cur.fetchone() is None:
            raise ValueError(
                f"Run {run_id} not found. Call start_run() first."
            )

        cur.execute(
            """
            SELECT
                COUNT(*) AS total,
                COUNT(*) FILTER (WHERE NOT passed) AS failed
            FROM audit.quality_checks
            WHERE run_id = %s
              AND NOT starts_with(check_name, 'warehouse_')
            """,
            (run_id,),
        )

        q = cur.fetchone()

        if q["total"] == 0:
            raise QualityGateError(
                "Run quality checks before loading."
            )

        if q["failed"] > 0:
            raise QualityGateError(
                "Quality checks failed; warehouse load blocked."
            )

        # Rule 9: idempotency
        cur.execute(
            "DELETE FROM dw.fact_sales WHERE run_id = %s",
            (run_id,),
        )

        cur.execute(
            "DELETE FROM audit.rejected_rows WHERE run_id = %s",
            (run_id,),
        )

        cur.execute(
            "DELETE FROM audit.separated_records WHERE run_id = %s",
            (run_id,),
        )

        # Temporary staging table
        cur.execute(
            """
            CREATE TEMP TABLE stg (
                invoice_no TEXT,
                stock_code TEXT,
                description TEXT,
                quantity INT,
                unit_price NUMERIC(12,4),
                invoice_ts TIMESTAMP,
                customer_id TEXT,
                is_guest BOOLEAN,
                country TEXT,
                line_revenue NUMERIC(14,2),
                is_outlier BOOLEAN
            ) ON COMMIT DROP
            """
        )

        buf = io.StringIO()
        kept.to_csv(buf, index=False, header=False)
        buf.seek(0)

        cur.copy_expert(
            f"COPY stg ({', '.join(STG_COLS)}) "
            "FROM STDIN WITH (FORMAT csv)",
            buf,
        )

        # Dimensions: country
        cur.execute(
            """
            INSERT INTO dw.dim_country (country_name)
            SELECT DISTINCT country
            FROM stg
            ON CONFLICT DO NOTHING
            """
        )

        # Dimensions: product
        cur.execute(
            """
            INSERT INTO dw.dim_product
                (dataset_id, stock_code, description)
            SELECT
                %s,
                stock_code,
                MAX(description)
            FROM stg
            GROUP BY stock_code
            ON CONFLICT (dataset_id, stock_code)
            DO NOTHING
            """,
            (dataset_id,),
        )

        # Dimensions: customer
        cur.execute(
            """
            INSERT INTO dw.dim_customer
                (dataset_id, customer_id)
            SELECT DISTINCT %s, customer_id
            FROM stg
            WHERE NOT is_guest
            ON CONFLICT (dataset_id, customer_id)
            DO NOTHING
            """,
            (dataset_id,),
        )

        # Dimensions: date
        cur.execute(
            """
            INSERT INTO dw.dim_date
                (
                    date_key,
                    full_date,
                    year,
                    quarter,
                    month,
                    month_name,
                    day,
                    day_of_week
                )
            SELECT
                to_char(d, 'YYYYMMDD')::int,
                d,
                EXTRACT(YEAR FROM d),
                EXTRACT(QUARTER FROM d),
                EXTRACT(MONTH FROM d),
                trim(to_char(d, 'FMMonth')),
                EXTRACT(DAY FROM d),
                EXTRACT(ISODOW FROM d)
            FROM (
                SELECT DISTINCT invoice_ts::date AS d
                FROM stg
            ) x
            ON CONFLICT (date_key) DO NOTHING
            """
        )

        # Fact table
        cur.execute(
            """
            INSERT INTO dw.fact_sales
                (
                    run_id,
                    date_key,
                    product_key,
                    customer_key,
                    country_key,
                    invoice_no,
                    invoice_ts,
                    quantity,
                    unit_price,
                    line_revenue,
                    is_guest,
                    is_outlier
                )
            SELECT
                %s,
                to_char(s.invoice_ts, 'YYYYMMDD')::int,
                p.product_key,
                CASE
                    WHEN s.is_guest THEN 0
                    ELSE c.customer_key
                END,
                co.country_key,
                s.invoice_no,
                s.invoice_ts,
                s.quantity,
                s.unit_price,
                s.line_revenue,
                s.is_guest,
                s.is_outlier
            FROM stg s
            JOIN dw.dim_product p
                ON p.dataset_id = %s
                AND p.stock_code = s.stock_code
            JOIN dw.dim_country co
                ON co.country_name = s.country
            LEFT JOIN dw.dim_customer c
                ON c.dataset_id = %s
                AND c.customer_id = s.customer_id
            """,
            (run_id, dataset_id, dataset_id),
        )

        inserted = cur.rowcount

        # Audit copies
        if rejected is not None:
            _load_rejected(cur, run_id, rejected)

        if separated is not None:
            _load_separated(cur, run_id, separated)

        # Rule 13: reconciliation before commit
        checks = compare_warehouse(
            cur,
            run_id,
            len(kept),
            kept["line_revenue"].sum(),
        )

        if not all(check[3] for check in checks):
            raise ReconciliationError(checks)

        save_reconciliation(cur, run_id, checks)

        # Reset failed status after a successful retry.
        cur.execute(
            """
            UPDATE audit.etl_runs
            SET status = 'RUNNING',
                finished_at = NULL,
                error_message = NULL
            WHERE run_id = %s
            """,
            (run_id,),
        )

    return inserted


def load_warehouse(
    run_id,
    dataset_id,
    kept_path,
    separated_path=None,
    rejected_path=None,
    unavailable_internal_columns=None,
):
    """
    Load one run into the warehouse.

    Safe to retry with the same run_id.
    """
    kept_df = pd.read_parquet(kept_path)

    kept = prepare_kept(
        kept_df,
        unavailable_internal_columns=unavailable_internal_columns,
    )

    separated = (
        pd.read_parquet(separated_path)
        if separated_path
        else None
    )

    rejected = (
        pd.read_parquet(rejected_path)
        if rejected_path
        else None
    )

    try:
        inserted = _load_once(
            run_id,
            dataset_id,
            kept,
            separated,
            rejected,
        )

    except Exception as e:
        mark_failed(run_id, str(e))

        if isinstance(e, ReconciliationError):
            # The original transaction rolled back.
            # Save reconciliation evidence separately.
            with db() as cur:
                save_reconciliation(
                    cur,
                    run_id,
                    e.checks,
                )

        raise

    return {
        "run_id": run_id,
        "fact_rows": inserted,
        "revenue": round(
            float(kept["line_revenue"].sum()),
            2,
        ),
    }
