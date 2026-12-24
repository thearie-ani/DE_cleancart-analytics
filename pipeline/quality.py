
"""Quality gate + reconciliation checks (Rules 4, 11, 13)."""

from pipeline.auth import db

NULL_CHECK_COLUMNS = [
    "invoice_no",
    "stock_code",
    "invoice_date",
    "quantity",
    "unit_price",
    "line_revenue",
]


class QualityGateError(Exception):
    """Raised when a quality check fails and loading must stop."""


class ReconciliationError(QualityGateError):
    """Warehouse totals differ from the clean data."""

    def __init__(self, checks):
        super().__init__("Reconciliation failed: warehouse != Spark totals.")
        self.checks = checks


# ---------- audit.etl_runs helpers ----------

def start_run(
    run_id,
    dataset_id,
    source_filename=None,
    file_sha256=None,
    airflow_dag_run_id=None,
):
    """Create or restart the audit row for this run."""
    with db() as cur:
        cur.execute(
            """
            INSERT INTO audit.etl_runs
                (run_id, dataset_id, source_filename, file_sha256,
                 airflow_dag_run_id, status)
            VALUES (%s, %s, %s, %s, %s, 'RUNNING')
            ON CONFLICT (run_id) DO UPDATE SET
                dataset_id = EXCLUDED.dataset_id,
                source_filename = EXCLUDED.source_filename,
                file_sha256 = EXCLUDED.file_sha256,
                airflow_dag_run_id = EXCLUDED.airflow_dag_run_id,
                status = 'RUNNING',
                started_at = NOW(),
                finished_at = NULL,
                error_message = NULL
            """,
            (
                run_id,
                dataset_id,
                source_filename,
                file_sha256,
                airflow_dag_run_id,
            ),
        )


def mark_failed(run_id, message):
    """Mark an ETL run as failed."""
    with db() as cur:
        cur.execute(
            """
            UPDATE audit.etl_runs
            SET status = 'FAILED',
                finished_at = NOW(),
                error_message = %s
            WHERE run_id = %s
            """,
            (message, run_id),
        )


def _add_check(cur, run_id, name, expected, actual, passed, details=""):
    """Save a quality check."""
    cur.execute(
        """
        INSERT INTO audit.quality_checks
            (run_id, check_name, expected_value, actual_value, passed, details)
        VALUES (%s, %s, %s, %s, %s, %s)
        """,
        (run_id, name, str(expected), str(actual), bool(passed), details),
    )


# ---------- checks before loading ----------

def run_quality_checks(
    run_id,
    counts,
    kept_df=None,
    raise_on_fail=False,
    unavailable_columns=None,
):
    """Run quality checks before warehouse loading."""

    results = []
    unavailable_columns = set(unavailable_columns or [])

    raw_rows = int(counts.get("raw_rows", 0))
    kept_rows = int(counts.get("kept_rows", 0))

    separated_rows = (
        int(counts.get("separated_rows", 0))
        + int(counts.get("separated_returns", 0))
        + int(counts.get("separated_fees", 0))
    )

    rejected_rows = int(counts.get("rejected_rows", 0))

    reconciled_total = kept_rows + separated_rows + rejected_rows

    results.append(
        (
            "row_reconciliation",
            raw_rows,
            reconciled_total,
            raw_rows == reconciled_total,
            "Raw rows = kept + separated + rejected",
        )
    )

    if kept_df is not None:
        for col in NULL_CHECK_COLUMNS:
            if col in unavailable_columns:
                continue

            if col in kept_df.columns:
                nulls = int(kept_df[col].isna().sum())

                results.append(
                    (
                        f"no_nulls_{col}",
                        0,
                        nulls,
                        nulls == 0,
                        "Kept rows must not have missing values",
                    )
                )

    with db() as cur:
        cur.execute(
            "DELETE FROM audit.quality_checks WHERE run_id = %s",
            (run_id,),
        )

        for check in results:
            _add_check(cur, run_id, *check)

    passed = all(check[3] for check in results)

    if not passed and raise_on_fail:
        failed_checks = [
            check[0] for check in results if not check[3]
        ]

        raise QualityGateError(
            "Quality checks failed: " + ", ".join(failed_checks)
        )

    return passed


# ---------- check after loading (Rule 13) ----------

def compare_warehouse(cur, run_id, expected_rows, expected_revenue):
    """Compare warehouse totals with Spark totals."""

    cur.execute(
        """
        SELECT COUNT(*) AS n,
               COALESCE(SUM(line_revenue), 0) AS rev
        FROM dw.fact_sales
        WHERE run_id = %s
        """,
        (run_id,),
    )

    row = cur.fetchone()

    wh_rows = int(row["n"])
    wh_rev = round(float(row["rev"]), 2)

    exp_rows = int(expected_rows)
    exp_rev = round(float(expected_revenue), 2)

    diff = round(wh_rev - exp_rev, 2)

    return [
        (
            "warehouse_row_count",
            exp_rows,
            wh_rows,
            wh_rows == exp_rows,
            "dw.fact_sales rows == Spark kept rows",
        ),
        (
            "warehouse_revenue_total",
            exp_rev,
            wh_rev,
            diff == 0.0,
            f"difference = {diff:.2f}",
        ),
    ]


def save_reconciliation(cur, run_id, checks):
    """Replace this run's warehouse reconciliation checks."""

    cur.execute(
        """
        DELETE FROM audit.quality_checks
        WHERE run_id = %s
          AND check_name LIKE 'warehouse_%%'
        """,
        (run_id,),
    )

    for check in checks:
        _add_check(cur, run_id, *check)


def reconcile_warehouse(run_id, expected_rows, expected_revenue):
    """Compare Spark totals with warehouse totals."""

    with db() as cur:
        checks = compare_warehouse(
            cur,
            run_id,
            expected_rows,
            expected_revenue,
        )

        save_reconciliation(cur, run_id, checks)

    passed = all(check[3] for check in checks)

    if not passed:
        raise ReconciliationError(checks)

    return True


# ---------- Streamlit quality page ----------

def get_checks(run_id):
    """Return quality checks for the Streamlit Quality page."""

    with db() as cur:
        cur.execute(
            """
            SELECT check_name, expected_value, actual_value, passed, details
            FROM audit.quality_checks
            WHERE run_id = %s
            ORDER BY check_id
            """,
            (run_id,),
        )

        return cur.fetchall()
