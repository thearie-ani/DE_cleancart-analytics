"""Final pipeline step: confirm marts have data, then mark the run SUCCESS."""
from pipeline.auth import db
from pipeline.quality import mark_failed

MART_VIEWS = ["mart.v_sales_monthly", "mart.v_product_top",
              "mart.v_customer_summary", "mart.v_country_summary"]


def refresh_marts(run_id):
    """Marts are views, so they are always current. Verify, then mark SUCCESS."""
    try:
        with db() as cur:
            cur.execute("SELECT status FROM audit.etl_runs WHERE run_id = %s", (run_id,))
            run = cur.fetchone()
            if run is None:
                raise ValueError(f"Run {run_id} not found.")
            if run["status"] == "FAILED":
                raise ValueError("Run is FAILED; marts will not be published.")

            cur.execute("SELECT COUNT(*) AS n FROM dw.fact_sales WHERE run_id = %s", (run_id,))
            if cur.fetchone()["n"] == 0:
                raise ValueError("No fact rows loaded for this run.")

            counts = {}
            for view in MART_VIEWS:
                cur.execute(f"SELECT COUNT(*) AS n FROM {view} WHERE run_id = %s", (run_id,))
                counts[view] = cur.fetchone()["n"]
                if counts[view] == 0:
                    raise ValueError(f"{view} is empty for this run.")

            cur.execute("UPDATE audit.etl_runs SET status = 'SUCCESS', "
                        "finished_at = NOW(), error_message = NULL WHERE run_id = %s",
                        (run_id,))
        return counts
    except Exception as e:
        mark_failed(run_id, str(e))
        raise


# ---------- helpers for the Streamlit app (Run selector, Home page) ----------
def list_runs(dataset_id=None, only_success=True):
    sql = ("SELECT run_id, dataset_id, source_filename, status, started_at, finished_at, "
           "raw_rows, kept_rows, separated_returns, separated_fees, rejected_rows, "
           "flagged_outliers FROM audit.etl_runs WHERE 1=1")
    params = []
    if dataset_id:
        sql += " AND dataset_id = %s"
        params.append(dataset_id)
    if only_success:
        sql += " AND status = 'SUCCESS'"
    sql += " ORDER BY started_at DESC"
    with db() as cur:
        cur.execute(sql, params)
        return cur.fetchall()


def star_schema_counts():
    """Row counts of every warehouse table (for the Warehouse page)."""
    tables = ["dw.dim_date", "dw.dim_product", "dw.dim_customer",
              "dw.dim_country", "dw.fact_sales"]
    out = {}
    with db() as cur:
        for t in tables:
            cur.execute(f"SELECT COUNT(*) AS n FROM {t}")
            out[t] = cur.fetchone()["n"]
    return out
