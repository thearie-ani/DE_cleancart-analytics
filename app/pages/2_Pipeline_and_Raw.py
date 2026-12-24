import pandas as pd
import streamlit as st
from components import airflow_client as af
from components.auth_ui import require_login, require_permission
from components.data import head, path_of, read_json
from components.sidebar import run_selector

st.set_page_config(page_title="Pipeline & Raw", page_icon="🔧", layout="wide")

user = require_login()
require_permission(user, "view_raw_airflow")
dataset, run_id = run_selector()

st.title("🔧 Pipeline & Raw")

tab_runs, tab_raw = st.tabs(["Airflow runs & logs", "Raw data"])

with tab_runs:
    try:
        runs = af.list_dag_runs()
    except Exception as e:
        st.error(f"Cannot reach Airflow: {e}")
        runs = []
    if runs:
        st.dataframe(pd.DataFrame(runs)[["dag_run_id", "state", "start_date", "end_date"]], hide_index=True)
        pick = st.selectbox("Inspect a run", [r["dag_run_id"] for r in runs])
        try:
            tis = af.task_instances(pick)
            st.dataframe(pd.DataFrame(tis)[["task_id", "state", "try_number", "start_date", "end_date"]],
                         hide_index=True)
            task = st.selectbox("Show log of task", [t["task_id"] for t in tis])
            tries = next(t["try_number"] for t in tis if t["task_id"] == task)
            if st.button("Load log"):
                st.code(af.task_log(pick, task, tries)[-8000:] or "(empty log)", language="text")
        except Exception as e:
            st.warning(f"Could not load task details: {e}")

with tab_raw:
    if not run_id:
        st.info("Select a run in the sidebar.")
    else:
        manifest = read_json(path_of(run_id, "manifest"))
        if manifest:
            st.markdown("**SHA-256 of the original file**")
            st.code(manifest.get("sha256", "(missing)"))
            a, b, c = st.columns(3)
            a.metric("File", manifest.get("source_filename", "–"))
            b.metric("Rows", f"{manifest.get('row_count', 0):,}")
            c.metric("Columns", manifest.get("column_count", "–"))
            with st.expander("Full manifest"):
                st.json(manifest)
        else:
            st.warning("No manifest.json found for this run.")
        st.markdown("**Raw data preview (first 100 rows, unchanged)**")
        preview = head(path_of(run_id, "raw"))
        if preview.empty:
            st.info("raw.parquet not found.")
        else:
            st.dataframe(preview)
