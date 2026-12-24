
"""Database + parquet helpers shared by all pages."""

import pandas as pd
import pyarrow.dataset as pads
import streamlit as st

from sqlalchemy import create_engine, text

from components.config import DATA, DB_URL


# ---------- database connection ----------

@st.cache_resource
def engine():
    return create_engine(DB_URL, pool_pre_ping=True)


@st.cache_data(ttl=30, show_spinner=False)
def query(sql: str, params: dict | None = None) -> pd.DataFrame:
    with engine().connect() as conn:
        return pd.read_sql(text(sql), conn, params=params or {})


def q(sql: str, **params) -> pd.DataFrame:
    return query(sql, params)


# ---------- runs and datasets ----------

def list_runs() -> pd.DataFrame:
    """Return pipeline runs with their actual dataset IDs."""

    try:
        df = query("""
            SELECT
                run_id,
                dataset_id AS dataset,
                status,
                started_at,
                finished_at,
                raw_rows,
                kept_rows
            FROM audit.etl_runs
            ORDER BY started_at DESC
        """)

        if df.empty:
            return pd.DataFrame(
                columns=[
                    "run_id",
                    "dataset",
                    "status",
                    "started_at",
                    "finished_at",
                    "raw_rows",
                    "kept_rows",
                ]
            )

        df["dataset"] = df["dataset"].astype(str)
        df["run_id"] = df["run_id"].astype(str)

        return df

    except Exception as exc:
        st.error(f"Could not load pipeline runs: {exc}")

        return pd.DataFrame(
            columns=[
                "run_id",
                "dataset",
                "status",
                "started_at",
                "finished_at",
                "raw_rows",
                "kept_rows",
            ]
        )


# ---------- parquet paths ----------

def path_of(run_id: str, kind: str):
    paths = {
        "raw": DATA / "raw" / run_id / "raw.parquet",
        "kept": DATA / "processed" / run_id / "kept.parquet",
        "separated": DATA / "processed" / run_id / "separated.parquet",
        "rejected": DATA / "processed" / run_id / "rejected.parquet",
        "manifest": DATA / "raw" / run_id / "manifest.json",
    }

    if kind not in paths:
        raise ValueError(f"Unknown parquet type: {kind}")

    return paths[kind]


# ---------- parquet reading ----------

def count_rows(path):
    """Count rows in either a parquet file or parquet directory."""

    return (
        pads.dataset(str(path)).count_rows()
        if path.exists()
        else None
    )


def head(path, n=100) -> pd.DataFrame:
    """Read the first n rows."""

    return (
        pads.dataset(str(path)).head(n).to_pandas()
        if path.exists()
        else pd.DataFrame()
    )


def read_all(path) -> pd.DataFrame:
    """Read all rows from a parquet file or directory."""

    return (
        pd.read_parquet(path)
        if path.exists()
        else pd.DataFrame()
    )


# ---------- invoice tracing ----------

def norm(name: str) -> str:
    return name.lower().replace("_", "").replace(" ", "")


def trace(run_id: str, kind: str, invoice: str) -> pd.DataFrame:
    """Find all rows belonging to one invoice."""

    path = path_of(run_id, kind)

    if not path.exists():
        return pd.DataFrame()

    dataset = pads.dataset(str(path))

    column = next(
        (
            name
            for name in dataset.schema.names
            if norm(name) == "invoiceno"
        ),
        None,
    )

    if column is None:
        return pd.DataFrame()

    return dataset.to_table(
        filter=pads.field(column).cast("string") == invoice
    ).to_pandas()


# ---------- pipeline run counts ----------

def run_counts(run_id: str) -> dict:
    """Return row counts and reconciliation information."""

    raw = count_rows(path_of(run_id, "raw"))
    kept = count_rows(path_of(run_id, "kept"))

    separated = count_rows(path_of(run_id, "separated"))
    rejected = count_rows(path_of(run_id, "rejected"))

    returns = None
    fees = None

    try:
        separated_path = path_of(run_id, "separated")

        if separated_path.exists():
            outcomes = pd.read_parquet(
                separated_path,
                columns=["outcome"],
            )["outcome"].value_counts()

            returns = int(
                outcomes.get("SEPARATED_RETURN", 0)
            )

            fees = int(
                outcomes.get("SEPARATED_FEE", 0)
            )

    except Exception:
        pass

    parts = [kept, separated, rejected]

    reconciled = (
        None
        if raw is None or any(value is None for value in parts)
        else raw == sum(parts)
    )

    return {
        "raw": raw,
        "kept": kept,
        "separated": separated,
        "rejected": rejected,
        "returns": returns,
        "fees": fees,
        "reconciled": reconciled,
        "diff": (
            None
            if reconciled is None
            else raw - sum(parts)
        ),
    }


# ---------- warehouse metrics ----------

def warehouse_fact_rows(run_id: str):
    """Return the number of fact rows loaded for a pipeline run."""

    try:
        result = q(
            """
            SELECT COUNT(*) AS n
            FROM dw.fact_sales
            WHERE run_id = :r
            """,
            r=run_id,
        )

        return int(result["n"].iloc[0])

    except Exception as exc:
        st.error(f"Could not retrieve warehouse fact rows: {exc}")
        return None
