"""Database + parquet helpers shared by all pages."""
import pandas as pd
import pyarrow.dataset as pads
import streamlit as st
from sqlalchemy import create_engine, text

from components.config import DATA, DB_URL


@st.cache_resource
def engine():
    return create_engine(DB_URL, pool_pre_ping=True)


@st.cache_data(ttl=30, show_spinner=False)
def query(sql: str, params: dict | None = None) -> pd.DataFrame:
    with engine().connect() as conn:
        return pd.read_sql(text(sql), conn, params=params or {})


def q(sql: str, **params) -> pd.DataFrame:
    return query(sql, params)


# ---------- runs ----------
def list_runs() -> pd.DataFrame:
    """Runs from audit.etl_runs; falls back to scanning data/raw/ so the UI works before Task 4 is done."""
    try:
        df = query("SELECT * FROM audit.etl_runs ORDER BY started_at DESC")
        if "dataset" not in df:
            df["dataset"] = "uci_online_retail"
        return df
    except Exception:
        raw = DATA / "raw"
        ids = sorted([p.name for p in raw.iterdir() if p.is_dir()], reverse=True) if raw.exists() else []
        return pd.DataFrame({"run_id": ids, "dataset": ["unknown"] * len(ids)})


# ---------- parquet ----------
def path_of(run_id: str, kind: str):
    return {
        "raw": DATA / "raw" / run_id / "raw.parquet",
        "kept": DATA / "processed" / run_id / "kept.parquet",
        "separated": DATA / "processed" / run_id / "separated.parquet",
        "rejected": DATA / "processed" / run_id / "rejected.parquet",
        "manifest": DATA / "raw" / run_id / "manifest.json",
    }[kind]


def count_rows(path):
    # pyarrow.dataset handles both a single file and a Spark-style folder of part files
    return pads.dataset(str(path)).count_rows() if path.exists() else None


def head(path, n=100) -> pd.DataFrame:
    return pads.dataset(str(path)).head(n).to_pandas() if path.exists() else pd.DataFrame()


def read_all(path) -> pd.DataFrame:
    return pd.read_parquet(path) if path.exists() else pd.DataFrame()


def norm(name: str) -> str:
    return name.lower().replace("_", "").replace(" ", "")


def trace(run_id: str, kind: str, invoice: str) -> pd.DataFrame:
    """All rows of one invoice in one stage file (column name matched loosely: InvoiceNo / invoice_no)."""
    p = path_of(run_id, kind)
    if not p.exists():
        return pd.DataFrame()
    d = pads.dataset(str(p))
    col = next((n for n in d.schema.names if norm(n) == "invoiceno"), None)
    if col is None:
        return pd.DataFrame()
    return d.to_table(filter=pads.field(col).cast("string") == invoice).to_pandas()


def run_counts(run_id: str) -> dict:
    raw, kept = count_rows(path_of(run_id, "raw")), count_rows(path_of(run_id, "kept"))
    sep, rej = count_rows(path_of(run_id, "separated")), count_rows(path_of(run_id, "rejected"))
    returns = fees = None
    try:  # split of separated.parquet, if it has an `outcome` column
        o = pd.read_parquet(path_of(run_id, "separated"), columns=["outcome"])["outcome"].value_counts()
        returns, fees = int(o.get("SEPARATED_RETURN", 0)), int(o.get("SEPARATED_FEE", 0))
    except Exception:
        pass
    parts = [kept, sep, rej]
    reconciled = None if raw is None or any(x is None for x in parts) else raw == sum(parts)
    return dict(raw=raw, kept=kept, separated=sep, rejected=rej, returns=returns, fees=fees,
                reconciled=reconciled, diff=None if reconciled is None else raw - sum(parts))


def warehouse_fact_rows(run_id: str):
    try:
        return int(q("SELECT COUNT(*) n FROM dw.fact_sales WHERE run_id = :r", r=run_id)["n"][0])
    except Exception:
        return None
