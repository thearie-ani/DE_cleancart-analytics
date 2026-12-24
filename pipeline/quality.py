"""Quality gate + reconciliation checks (Rules 4, 11, 13)."""
from pipeline.auth import db   # reuse the same database connection helper

NULL_CHECK_COLUMNS = ["invoice_no", "stock_code", "invoice_date",
                      "quantity", "unit_price", "line_revenue"]


class QualityGateError(Exception):
    """Raised when a quality check fails and loading must stop."""


class ReconciliationError(QualityGateError):
    """Warehouse totals differ from the clean data. Carries the check results."""

    def __init__(self, checks):
        super().__init__("Reconciliation failed: warehouse != Spark totals.")
        self.checks = checks


# ---------- audit.etl_runs helpers ----------
def start_run(run_id, dataset_id, source_filename=None,
              file_sha256=None, airflow_dag_run_id=None):
    """Create (or restart) the audit row for this run."""
    with db() as cur:
        cur.execute(
            """INSERT INTO audit.etl_runs
                   (run_id, dataset_id, source_filename, file_sha256,
                    airflow_dag_run_id, status)
               VALUES (%s, %s, %s, %s, %s, 'RUNNING')
               ON CONFLICT (run_id) DO UPDATE SET
                   dataset_id = EXCLUDED.dataset_id,
                   source_filename = EXCLUDED.source_filename,
                   file_sha256 = EXCLUDED.file_sha256,
                   airflow_dag_run_id = EXCLUDED.airflow_dag_run_id,
                   status = 'RUNNING', started_at = NOW(),
                   finished_at = NULL, error_message = NULL""",
            (run_id, dataset_id, source_filename, file_sha256, airflow_dag_run_id),
        )


def mark_failed(run_id, message):
    with db() as cur:
        cur.execute(
            "UPDATE audit.etl_runs SET status = 'FAILED', finished_at = NOW(), "
            "error_message = %s WHERE run_id = %s", (message, run_id))


def _add_check(cur, run_id, name, expected, actual, passed, details=""):
    cur.execute(
        "INSERT INTO audit.quality_checks "
        "(run_id, check_name, expected_value, actual_value, passed, details) "
        "VALUES (%s, %s, %s, %s, %s, %s)",
        (run_id, name, str(expected), str(actual), bool(passed), details),
    )


# ---------- checks before loading ----------
def run_quality_checks(run_id, counts, kept_df=None, raise_on_fail=False):
    """
    counts = dict with: raw_rows, kept_rows, separated_returns,
             separated_fees, rejected_rows, flagged_outliers
    kept_df = optional pandas DataFrame of kept rows (for null checks)
    Returns True if every check passed.
    """
    total_out = (counts["kept_rows"] + counts["separated_returns"]
                 + counts["separated_fees"] + counts["rejected_rows"])
    results = []   # (name, expected, actual, passed, details)

    # Rule 4: 100% row accounting
    results.append(("row_accounting", counts["raw_rows"], total_out,
                    counts["raw_rows"] == total_out,
                    "Raw = Kept + Separated Returns + Separated Fees + Rejected"))

    # outliers are only flags on kept rows, so they can never exceed kept
    results.append(("outliers_within_kept", f"<= {counts['kept_rows']}",
                    counts["flagged_outliers"],
                    counts["flagged_outliers"] <= counts["kept_rows"], ""))

    # nothing should be empty
    results.append(("has_kept_rows", "> 0", counts["kept_rows"],
                    counts["kept_rows"] > 0, "At least one valid sale is needed"))

    # null checks on the kept data
    if kept_df is not None:
        for col in NULL_CHECK_COLUMNS:
            if col in kept_df.columns:
                nulls = int(kept_df[col].isna().sum())
                results.append((f"no_nulls_{col}", 0, nulls, nulls == 0,
                                "Kept rows must not have missing values"))

    with db() as cur:
        cur.execute("DELETE FROM audit.quality_checks WHERE run_id = %s", (run_id,))
        cur.execute(
            """UPDATE audit.etl_runs SET raw_rows=%s, kept_rows=%s,
                   separated_returns=%s, separated_fees=%s,
                   rejected_rows=%s, flagged_outliers=%s WHERE run_id=%s""",
            (counts["raw_rows"], counts["kept_rows"], counts["separated_returns"],
             counts["separated_fees"], counts["rejected_rows"],
             counts["flagged_outliers"], run_id))
        for name, exp, act, ok, det in results:
            _add_check(cur, run_id, name, exp, act, ok, det)

    failed = [r[0] for r in results if not r[3]]
    if failed:
        msg = "Quality checks failed: " + ", ".join(failed)
        mark_failed(run_id, msg)          # Rule 11: failed checks halt loading
        if raise_on_fail:
            raise QualityGateError(msg)
        return False
    return True


# ---------- check after loading (Rule 13) ----------
def compare_warehouse(cur, run_id, expected_rows, expected_revenue):
    """Compare totals using the caller's cursor (sees uncommitted rows)."""
    cur.execute(
        "SELECT COUNT(*) AS n, COALESCE(SUM(line_revenue), 0) AS rev "
        "FROM dw.fact_sales WHERE run_id = %s", (run_id,))
    row = cur.fetchone()
    wh_rows, wh_rev = int(row["n"]), round(float(row["rev"]), 2)
    exp_rev = round(float(expected_revenue), 2)
    diff = round(wh_rev - exp_rev, 2)
    # each check: (name, expected, actual, passed, details)
    return [
        ("warehouse_row_count", int(expected_rows), wh_rows,
         wh_rows == int(expected_rows), "dw.fact_sales rows == Spark kept rows"),
        ("warehouse_revenue_total", exp_rev, wh_rev,
         diff == 0.0, f"difference = {diff:.2f}"),
    ]


def save_reconciliation(cur, run_id, checks):
    """Replace this run's warehouse_* rows in audit.quality_checks."""
    cur.execute("DELETE FROM audit.quality_checks WHERE run_id = %s "
                "AND check_name LIKE 'warehouse_%%'", (run_id,))
    for check in checks:
        _add_check(cur, run_id, *check)


def reconcile_warehouse(run_id, expected_rows, expected_revenue):
    """Compare Spark clean totals with the warehouse (difference must be 0.00)."""
    with db() as cur:
        checks = compare_warehouse(cur, run_id, expected_rows, expected_revenue)
        save_reconciliation(cur, run_id, checks)
    return all(check[3] for check in checks)


def get_checks(run_id):
    """For the Streamlit Quality page."""
    with db() as cur:
        cur.execute("SELECT check_name, expected_value, actual_value, passed, details "
                    "FROM audit.quality_checks WHERE run_id = %s ORDER BY check_id",
                    (run_id,))
        return cur.fetchall()