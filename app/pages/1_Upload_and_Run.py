from datetime import datetime

import pandas as pd
import streamlit as st
import yaml

st.set_page_config(page_title="Upload & Run", page_icon="📤", layout="wide")

from components import airflow_client as af
from components.auth_ui import require_login, require_role
from components.config import INTERNAL_COLUMNS, LANDING, MAPPINGS, OPS, TASKS
from components.data import norm
from components.sidebar import run_selector

user = require_login()
require_role(user, OPS)
run_selector()

st.title("📤 Upload & Run")

ICON = {"success": "✅", "running": "⏳", "failed": "❌", "up_for_retry": "🔁", "queued": "🕒",
        "scheduled": "🕒", "upstream_failed": "⚠️", "skipped": "⏭️"}


def read_header(file) -> list[str]:
    if file.name.lower().endswith(".csv"):
        cols = pd.read_csv(file, nrows=0, encoding_errors="replace").columns
    else:
        cols = pd.read_excel(file, nrows=0).columns
    file.seek(0)
    return [str(c) for c in cols]


def save_mapping(name: str, columns: dict) -> str:
    MAPPINGS.mkdir(parents=True, exist_ok=True)
    stem = "".join(ch if ch.isalnum() or ch in "-_" else "_" for ch in name.strip()) or "custom"
    (MAPPINGS / f"{stem}.yaml").write_text(
        yaml.safe_dump({"name": stem, "columns": columns}, sort_keys=False), encoding="utf-8")
    return stem


file = st.file_uploader("1 · Sales file (.xlsx or .csv)", type=["xlsx", "csv"])
if not file:
    st.info("Upload a file to start.")
    st.stop()

try:
    header = read_header(file)
except Exception as e:
    st.error(f"Could not read the file: {e}")
    st.stop()
st.caption(f"Found {len(header)} columns: {', '.join(header)}")

st.markdown("**2 · Column mapping**")
existing = sorted(p.stem for p in MAPPINGS.glob("*.yaml")) if MAPPINGS.exists() else []
mode = st.radio("Mapping", ["Use an existing mapping", "Create a custom mapping"],
                horizontal=True, label_visibility="collapsed")

mapping_name, custom_cols, ready = None, {}, False
if mode == "Use an existing mapping":
    if not existing:
        st.warning("No mapping files in configs/mappings/ yet. Create a custom one.")
    else:
        mapping_name = st.selectbox("Mapping", existing)
        try:  # fail fast: do the file's columns match the mapping?
            spec = yaml.safe_load((MAPPINGS / f"{mapping_name}.yaml").read_text(encoding="utf-8"))
            needed = spec.get("required_source_columns", [])
            missing = [c for c in needed if c not in header]
            if missing:
                st.error(f"This file is missing columns required by '{mapping_name}': {', '.join(map(str, missing))}")
            else:
                st.success("All required columns found.")
                ready = True
        except Exception:
            st.info("Could not pre-check this mapping; the pipeline will validate it.")
            ready = True
else:
    new_name = st.text_input("Name for this mapping", value="custom_mapping")
    cols = st.columns(4)
    for i, internal in enumerate(INTERNAL_COLUMNS):
        guess = next((h for h in header if norm(h) == norm(internal)), None)
        opts = ["— choose —"] + header
        custom_cols[internal] = cols[i % 4].selectbox(
            internal, opts, index=opts.index(guess) if guess else 0, key=f"map_{internal}")
    chosen = list(custom_cols.values())
    if "— choose —" in chosen:
        st.warning("Map every internal column to a column of your file.")
    elif len(set(chosen)) < len(chosen):
        st.warning("Each file column can be used only once.")
    else:
        ready = True
        if st.button("Save mapping only"):
            mapping_name = save_mapping(new_name, custom_cols)
            st.success(f"Saved configs/mappings/{mapping_name}.yaml")

dataset = st.text_input("3 · Dataset name", value=(mapping_name or "custom").replace("custom_", ""))

if st.button("▶ Upload and run pipeline", type="primary", disabled=not ready or not dataset.strip()):
    if mode == "Create a custom mapping":
        mapping_name = save_mapping(new_name, custom_cols)
    run_id = datetime.now().strftime("%Y%m%dT%H%M%S")
    dest = LANDING / run_id
    dest.mkdir(parents=True, exist_ok=True)
    (dest / file.name).write_bytes(file.getbuffer())
    try:
        af.trigger(run_id, {
            "run_id": run_id,
            "dataset_id": dataset.strip(),
            "source_file": f"landing/{run_id}/{file.name}",
            "config_path": f"/opt/cleancart/configs/mappings/{mapping_name}.yaml",
        })
        st.session_state["active_run"] = run_id
    except Exception as e:
        st.error(f"Could not start the Airflow DAG: {e}")

active = st.session_state.get("active_run")
if active:
    st.divider()
    st.subheader(f"Live status · run {active}")

    @st.fragment(run_every=3)
    def live_status(run_id):
        try:
            dr, tis = af.get_dag_run(run_id), {t["task_id"]: t for t in af.task_instances(run_id)}
        except Exception as e:
            st.warning(f"Waiting for Airflow… ({e})")
            return
        st.markdown(f"Overall: {ICON.get(dr['state'], '⚪')} **{dr['state']}**")
        for t in TASKS:
            ti = tis.get(t, {})
            tries = f" (try {ti['try_number']})" if ti.get("try_number", 0) > 1 else ""
            st.write(f"{ICON.get(ti.get('state'), '⚪')} `{t}` {ti.get('state') or 'waiting'}{tries}")
        if dr["state"] == "success":
            st.success("Done! Pick this Run ID in the sidebar to see the results.")

    live_status(active)
