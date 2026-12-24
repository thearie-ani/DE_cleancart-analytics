
from datetime import datetime

import pandas as pd
import streamlit as st
import yaml

st.set_page_config(
    page_title="Upload & Run",
    page_icon="📤",
    layout="wide",
)

from components import airflow_client as af
from components.auth_ui import require_login
from components.config import INTERNAL_COLUMNS, LANDING, MAPPINGS, TASKS
from components.data import norm
from components.permissions import require_permission
from components.sidebar import run_selector


user = require_login()
require_permission(user, "upload_data")
require_permission(user, "run_pipeline")

run_selector()

st.title("Upload & Run")

ICON = {
    "success": "✅",
    "running": "⏳",
    "failed": "❌",
    "queued": "🕒",
    "scheduled": "🕒",
    "upstream_failed": "⚠️",
    "skipped": "⏭️",
}


def read_header(file):
    if file.name.lower().endswith(".csv"):
        cols = pd.read_csv(
            file,
            nrows=0,
            encoding_errors="replace",
        ).columns
    else:
        cols = pd.read_excel(file, nrows=0).columns

    file.seek(0)
    return [str(c) for c in cols]


def save_mapping(name, columns):
    MAPPINGS.mkdir(parents=True, exist_ok=True)

    stem = "".join(
        ch if ch.isalnum() or ch in "-_" else "_"
        for ch in name.strip()
    ) or "custom"

    mapping_path = MAPPINGS / f"{stem}.yaml"

    mapping_path.write_text(
        yaml.safe_dump(
            {"name": stem, "columns": columns},
            sort_keys=False,
        ),
        encoding="utf-8",
    )

    return stem


file = st.file_uploader(
    "1 · Sales file (.xlsx or .csv)",
    type=["xlsx", "csv"],
)

if not file:
    st.info("Upload a file to start.")
    st.stop()

try:
    header = read_header(file)
except Exception as exc:
    st.error(f"Could not read the file: {exc}")
    st.stop()

st.caption(
    f"Found {len(header)} columns: {', '.join(header)}"
)

st.markdown("**2 · Column mapping**")

existing = (
    sorted(p.stem for p in MAPPINGS.glob("*.yaml"))
    if MAPPINGS.exists()
    else []
)

mode = st.radio(
    "Mapping",
    ["Use an existing mapping", "Create a custom mapping"],
    horizontal=True,
    label_visibility="collapsed",
)

mapping_name = None
custom_cols = {}
ready = False
new_name = "custom_mapping"

if mode == "Use an existing mapping":

    if not existing:
        st.warning(
            "No mapping files found. Create a custom mapping."
        )
    else:
        mapping_name = st.selectbox("Mapping", existing)

        try:
            spec = yaml.safe_load(
                (MAPPINGS / f"{mapping_name}.yaml").read_text(
                    encoding="utf-8"
                )
            )

            needed = spec.get("required_source_columns", [])
            missing = [c for c in needed if c not in header]

            if missing:
                st.error(
                    "Missing required columns: "
                    + ", ".join(map(str, missing))
                )
            else:
                st.success("Required columns found.")
                ready = True

        except Exception as exc:
            st.error(f"Could not read mapping: {exc}")

else:
    new_name = st.text_input(
        "Name for this mapping",
        value="custom_mapping",
    )

    cols = st.columns(4)

    for i, internal in enumerate(INTERNAL_COLUMNS):
        guess = next(
            (h for h in header if norm(h) == norm(internal)),
            None,
        )

        options = ["— choose —"] + header

        custom_cols[internal] = cols[i % 4].selectbox(
            internal,
            options,
            index=options.index(guess) if guess else 0,
            key=f"map_{internal}",
        )

    chosen = list(custom_cols.values())

    if "— choose —" in chosen:
        st.warning("Map every internal column.")
    elif len(set(chosen)) < len(chosen):
        st.warning("Each file column can only be used once.")
    else:
        ready = True

        if st.button("Save mapping only"):
            mapping_name = save_mapping(new_name, custom_cols)
            st.success(
                f"Saved configs/mappings/{mapping_name}.yaml"
            )

dataset = st.text_input(
    "3 · Dataset name",
    value=(mapping_name or "custom").replace("custom_", ""),
)

if st.button(
    "▶ Upload and run pipeline",
    type="primary",
    disabled=not ready or not dataset.strip(),
):
    try:
        if mode == "Create a custom mapping":
            mapping_name = save_mapping(new_name, custom_cols)

        run_id = datetime.now().strftime("%Y%m%dT%H%M%S")

        dest = LANDING / run_id
        dest.mkdir(parents=True, exist_ok=True)

        (dest / file.name).write_bytes(file.getbuffer())

        af.trigger(
            run_id,
            {
                "run_id": run_id,
                "dataset_id": dataset.strip(),
                "source_file": f"landing/{run_id}/{file.name}",
                "config_path": (
                    f"/opt/cleancart/configs/mappings/"
                    f"{mapping_name}.yaml"
                ),
            },
        )

        st.session_state["active_run"] = run_id
        st.success(f"Pipeline started: {run_id}")

    except Exception as exc:
        st.error(f"Could not start pipeline: {exc}")


active = st.session_state.get("active_run")

if active:
    st.divider()
    st.subheader(f"Live status · run {active}")

    @st.fragment(run_every=3)
    def live_status(run_id):
        try:
            dr = af.get_dag_run(run_id)
            task_instances = {
                t["task_id"]: t
                for t in af.task_instances(run_id)
            }
        except Exception as exc:
            st.warning(f"Waiting for Airflow: {exc}")
            return

        state = dr["state"]
        st.markdown(
            f"Overall: {ICON.get(state, '⚪')} **{state}**"
        )

        for task_id in TASKS:
            ti = task_instances.get(task_id, {})
            tries = (
                f" (try {ti['try_number']})"
                if ti.get("try_number", 0) > 1
                else ""
            )

            st.write(
                f"{ICON.get(ti.get('state'), '⚪')} "
                f"`{task_id}` "
                f"{ti.get('state') or 'waiting'}{tries}"
            )

        if state == "success":
            st.success(
                "Pipeline completed. Select this Run ID "
                "in the sidebar to view results."
            )

    live_status(active)
