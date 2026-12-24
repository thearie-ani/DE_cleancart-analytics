import json

import pandas as pd
import streamlit as st

st.set_page_config(page_title="Pipeline & Raw", page_icon="🔧", layout="wide")

from components import airflow_client as af
from components.auth_ui import require_login, require_role
from components.config import STAFF
from components.data import head, path_of
from components.sidebar import run_selector

user = require_login()
require_role(user, STAFF)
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
        df = pd.DataFrame(runs)[["dag_run_id", "state", "start_date", "end_date"]]
        st.dataframe(df, hide_index=True)
        pick = st.selectbox("Inspect a run", [r["dag_run_id"] for r in runs])
        rid = pick.removeprefix("manual__")
        try:
            tis = af.task_instances(rid)
            st.dataframe(pd.DataFrame(tis)[["task_id", "state", "try_number", "start_date", "end_date"]],
                         hide_index=True)
            task = st.selectbox("Show log of task", [t["task_id"] for t in tis])
            tries = next(t["try_number"] for t in tis if t["task_id"] == task)
            if st.button("Load log"):
                st.code(af.task_log(rid, task, tries)[-8000:] or "(empty log)", language="text")
        except Exception as e:
            st.warning(f"Could not load task details: {e}")

with tab_raw:
    if not run_id:
        st.info("Select a run in the sidebar.")
    else:
        mp = path_of(run_id, "manifest")
        if mp.exists():
            m = json.loads(mp.read_text(encoding="utf-8"))
            sha = m.get("sha256") or m.get("checksum") or m.get("sha_256")
            if sha:
                st.markdown("**SHA-256 of the original file**")
                st.code(sha)
            with st.expander("Full manifest"):
                st.json(m)
        else:
            st.warning("No manifest.json found for this run.")
        st.markdown("**Raw data preview (first 100 rows, unchanged)**")
        prev = head(path_of(run_id, "raw"))
        st.dataframe(prev) if not prev.empty else st.info("raw.parquet not found.")
