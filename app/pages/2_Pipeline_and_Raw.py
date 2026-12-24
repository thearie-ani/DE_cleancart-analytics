
import json

import pandas as pd
import streamlit as st

st.set_page_config(
    page_title="Pipeline & Raw",
    page_icon="🔧",
    layout="wide",
)

from components import airflow_client as af
from components.auth_ui import require_login
from components.data import head, path_of
from components.permissions import has_permission
from components.sidebar import run_selector


user = require_login()
dataset, run_id = run_selector()

st.title("Pipeline & Raw")

tab_runs, tab_raw = st.tabs(
    ["Pipeline runs & logs", "Raw data"]
)

with tab_runs:
    try:
        runs = af.list_dag_runs()
    except Exception as exc:
        st.error(f"Cannot reach Airflow: {exc}")
        runs = []

    if runs:
        df = pd.DataFrame(runs)

        columns = [
            c for c in
            ["dag_run_id", "state", "start_date", "end_date"]
            if c in df.columns
        ]

        st.dataframe(
            df[columns],
            hide_index=True,
            use_container_width=True,
        )

        run_ids = [
            r["dag_run_id"]
            for r in runs
            if r.get("dag_run_id")
        ]

        if run_ids:
            selected = st.selectbox("Inspect a run", run_ids)
            rid = selected.removeprefix("manual__")

            try:
                task_instances = af.task_instances(rid)
                task_df = pd.DataFrame(task_instances)

                columns = [
                    c for c in
                    ["task_id", "state", "try_number",
                     "start_date", "end_date"]
                    if c in task_df.columns
                ]

                st.dataframe(
                    task_df[columns],
                    hide_index=True,
                    use_container_width=True,
                )

                if task_instances:
                    tasks = [
                        t["task_id"]
                        for t in task_instances
                    ]

                    task = st.selectbox("Select task log", tasks)

                    selected_task = next(
                        t for t in task_instances
                        if t["task_id"] == task
                    )

                    tries = selected_task.get("try_number", 1)

                    if st.button("Load log"):
                        log = af.task_log(rid, task, tries)
                        st.code(
                            log[-8000:] or "(empty log)",
                            language="text",
                        )

            except Exception as exc:
                st.warning(f"Could not load task details: {exc}")

    else:
        st.info("No Airflow runs found.")


with tab_raw:
    if not has_permission(user, "view_raw"):
        st.warning(
            "Raw file inspection is restricted to ADMIN and OPERATOR."
        )

    elif not run_id:
        st.info("Select a run in the sidebar.")

    else:
        manifest_path = path_of(run_id, "manifest")

        if manifest_path.exists():
            manifest = json.loads(
                manifest_path.read_text(encoding="utf-8")
            )

            sha = (
                manifest.get("sha256")
                or manifest.get("checksum")
                or manifest.get("sha_256")
            )

            if sha:
                st.markdown("**SHA-256 of the original file**")
                st.code(sha)

            with st.expander("Full manifest"):
                st.json(manifest)

        else:
            st.warning("No manifest.json found for this run.")

        st.markdown(
            "**Raw data preview (first 100 rows, unchanged)**"
        )

        preview = head(path_of(run_id, "raw"))

        if not preview.empty:
            st.dataframe(
                preview,
                use_container_width=True,
            )
        else:
            st.info("raw.parquet not found.")
