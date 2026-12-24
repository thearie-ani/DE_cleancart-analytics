"""Database + parquet helpers shared by all pages.
All SQL goes through pipeline.auth.db() (Task 4), so the app uses the same POSTGRES_* settings as the pipeline."""
import json
from decimal import Decimal

import pandas as pd
import pyarrow.dataset as pads
import streamlit as st
import yaml

from components.config import DATA, MAPPINGS


def _run_sql(sql: str, params: dict | None) -> pd.DataFrame:
    from pipeline.auth import db
    with db() as cur:
        cur.execute(sql, params or None)
        cols = [d.name for d in cur.description]
        df = pd.DataFrame(cur.fetchall(), columns=cols)
    for c in df.columns:  # NUMERIC columns arrive as Decimal; charts need floats
        if df[c].dtype == object:
            s = df[c].dropna()
            if len(s) and isinstance(s.iloc[0], Decimal):
                df[c] = df[c].astype(float)
    return df


@st.cache_data(ttl=30, show_spinner=False)
def query(sql: str, params: dict | None = None) -> pd.DataFrame:
    return _run_sql(sql, params)


def q(sql: str, **params) -> pd.DataFrame:
    """Run a SELECT with %(name)s placeholders. Cached for 30 seconds."""
    return query(sql, params)


# ---------- runs ----------
def list_runs() -> pd.DataFrame:
    """Runs from audit.etl_runs, plus any run found in data/raw/ that the database has no record of."""
    try:
        df = _run_sql("SELECT * FROM audit.etl_runs ORDER BY started_at DESC", None)
        df["dataset"] = df["dataset_id"]
        db_ok = True
    except Exception:
        df = pd.DataFrame(columns=["run_id", "dataset", "status"])
        db_ok = False

    raw = DATA / "raw"
    known = set(df["run_id"].astype(str))
    extra = [
        {"run_id": p.name,
         "dataset": read_json(path_of(p.name, "manifest")).get("dataset_id") or "unknown",
         "status": "not recorded in database"}
        for p in (raw.iterdir() if raw.exists() else [])
        if p.is_dir() and p.name not in known
    ]
    if extra:
        df = pd.concat([df, pd.DataFrame(extra)], ignore_index=True)

    df = df.sort_values("run_id", ascending=False)
    df.attrs["fallback"] = not db_ok
    return df


# ---------- parquet ----------
def path_of(run_id: str, kind: str):
    return {
        "raw": DATA / "raw" / run_id / "raw.parquet",
        "kept": DATA / "processed" / run_id / "kept.parquet",
        "separated": DATA / "processed" / run_id / "separated.parquet",
        "rejected": DATA / "processed" / run_id / "rejected.parquet",
        "samples": DATA / "processed" / run_id / "samples.json",
        "manifest": DATA / "raw" / run_id / "manifest.json",
    }[kind]


def count_rows(path):
    # pyarrow.dataset handles both a single file and a Spark-style folder of part files
    return pads.dataset(str(path)).count_rows() if path.exists() else None


def head(path, n=100) -> pd.DataFrame:
    return pads.dataset(str(path)).head(n).to_pandas() if path.exists() else pd.DataFrame()


def read_all(path) -> pd.DataFrame:
    return pd.read_parquet(path) if path.exists() else pd.DataFrame()


def read_json(path) -> dict:
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}


def norm(name: str) -> str:
    return name.lower().replace("_", "").replace(" ", "")


def raw_invoice_column(run_id: str):
    """Name of the invoice column in raw.parquet, taken from the dataset's YAML mapping (Task 2)."""
    try:
        dataset_id = read_json(path_of(run_id, "manifest")).get("dataset_id")
        spec = yaml.safe_load((MAPPINGS / f"{dataset_id}.yaml").read_text(encoding="utf-8"))
        return spec["column_mapping"]["invoice_no"]
    except Exception:
        return None


def trace(run_id: str, kind: str, invoice: str) -> pd.DataFrame:
    """All rows of one invoice in one stage file."""
    p = path_of(run_id, kind)
    if not p.exists():
        return pd.DataFrame()
    d = pads.dataset(str(p))
    names = d.schema.names
    col = raw_invoice_column(run_id) if kind == "raw" else None
    if col not in names:
        col = next((n for n in names if norm(n) == "invoiceno"), None)
    if col is None:
        return pd.DataFrame()
    return d.to_table(filter=pads.field(col).cast("string") == invoice).to_pandas()


def load_rejected(run_id: str) -> pd.DataFrame:
    """rejected.parquet, or the copy Task 4 stored in audit.rejected_rows."""
    df = read_all(path_of(run_id, "rejected"))
    if not df.empty:
        return df
    try:
        db_rows = _run_sql("SELECT rejection_reason, payload FROM audit.rejected_rows WHERE run_id = %(r)s", {"r": run_id})
        if db_rows.empty:
            return pd.DataFrame()
        payload = pd.json_normalize(db_rows["payload"].tolist())
        payload["rejection_reason"] = db_rows["rejection_reason"].values
        return payload
    except Exception:
        return pd.DataFrame()


# ---------- counts / reconciliation ----------
def _db_counts(run_id: str):
    r = q("SELECT raw_rows, kept_rows, separated_returns, separated_fees, rejected_rows, flagged_outliers "
          "FROM audit.etl_runs WHERE run_id = %(r)s", r=run_id)
    if r.empty or r.isna().any(axis=None):
        return None
    row = r.iloc[0]
    return {k: int(v) for k, v in row.items()}


def run_counts(run_id: str) -> dict:
    """Row accounting for one run. Prefers audit.etl_runs (Task 4), falls back to the parquet files."""
    out = dict(raw=None, kept=None, returns=None, fees=None, rejected=None, outliers=None, source="files")
    try:
        db = _db_counts(run_id)
    except Exception:
        db = None
    if db:
        out.update(raw=db["raw_rows"], kept=db["kept_rows"], returns=db["separated_returns"],
                   fees=db["separated_fees"], rejected=db["rejected_rows"], outliers=db["flagged_outliers"],
                   source="database")
    else:
        out.update(raw=count_rows(path_of(run_id, "raw")), kept=count_rows(path_of(run_id, "kept")),
                   rejected=count_rows(path_of(run_id, "rejected")))
        sep_path = path_of(run_id, "separated")
        if sep_path.exists():
            for col in ("classification", "record_type"):  # Task 3 writes `classification`, Task 4 expects `record_type`
                try:
                    v = pd.read_parquet(sep_path, columns=[col])[col].astype(str).str.upper().value_counts()
                    out["returns"] = int(v.get("SEPARATED_RETURN", 0) + v.get("RETURN", 0))
                    out["fees"] = int(v.get("SEPARATED_FEE", 0) + v.get("FEE", 0))
                    break
                except Exception:
                    continue
    parts = [out["kept"], out["returns"], out["fees"], out["rejected"]]
    out["separated"] = None if out["returns"] is None else out["returns"] + out["fees"]
    ok = out["raw"] is not None and all(x is not None for x in parts)
    out["reconciled"] = (out["raw"] == sum(parts)) if ok else None
    out["diff"] = (out["raw"] - sum(parts)) if ok else None
    return out


def warehouse_fact_rows(run_id: str):
    try:
        return int(q("SELECT COUNT(*) AS n FROM dw.fact_sales WHERE run_id = %(r)s", r=run_id)["n"][0])
    except Exception:
        return None