import re
from datetime import datetime

import pandas as pd
import streamlit as st
from components import airflow_client as af
from components.auth_ui import require_login, require_permission
from components.config import INTERNAL_COLUMNS, LANDING, MAPPINGS, MUST_MAP, TASKS
from components.sidebar import run_selector

from pipeline.config import (
    ConfigurationError,
    SchemaValidationError,
    load_mapping_config,
    save_mapping_config,
    validate_mapping_config,
    validate_source_columns,
)

st.set_page_config(page_title="Upload & Run", page_icon="📤", layout="wide")

user = require_login()
require_permission(user, "upload_run")
run_selector()

st.title("📤 Upload & Run")

ICON = {"success": "✅", "running": "⏳", "failed": "❌", "up_for_retry": "🔁", "queued": "🕒",
        "scheduled": "🕒", "upstream_failed": "⚠️", "skipped": "⏭️"}
NOT_IN_FILE = "— not in my file —"
CHOOSE = "— choose —"


def read_header(file, encoding: str) -> list[str]:
    if file.name.lower().endswith(".csv"):
        cols = pd.read_csv(file, nrows=0, encoding=encoding, encoding_errors="replace").columns
    else:
        cols = pd.read_excel(file, nrows=0).columns
    file.seek(0)
    return [str(c) for c in cols]


def available_mappings() -> dict:
    found = {}
    for p in sorted(MAPPINGS.glob("*.yaml")) if MAPPINGS.exists() else []:
        try:
            cfg = load_mapping_config(p)
            found[cfg["dataset_id"]] = cfg
        except Exception:
            continue
    return found


file = st.file_uploader("1 · Sales file (.xlsx or .csv)", type=["xlsx", "csv"])
if not file:
    st.info("Upload a file to start.")
    st.stop()

st.markdown("**2 · Column mapping**")
mappings = available_mappings()
mode = st.radio("Mapping", ["Use an existing mapping", "Create a custom mapping"],
                horizontal=True, label_visibility="collapsed")

config, ready = None, False
if mode == "Use an existing mapping":
    if not mappings:
        st.warning("No valid mapping files in configs/mappings/. Create a custom one.")
        st.stop()
    dataset_id = st.selectbox("Dataset", list(mappings), format_func=lambda k: f"{mappings[k]['dataset_name']} ({k})")
    config = mappings[dataset_id]
    ext = file.name.rsplit(".", 1)[-1].lower()
    try:
        header = read_header(file, config.get("encoding", "utf-8"))
        if ext not in config["supported_formats"]:
            st.error(f"'{config['dataset_name']}' accepts: {', '.join(config['supported_formats'])}. You uploaded .{ext}.")
        else:
            validate_source_columns(header, config)  # same check the pipeline will do
            st.success("All required columns found.")
            ready = True
    except SchemaValidationError as e:
        st.error(str(e))
    except Exception as e:
        st.error(f"Could not read the file: {e}")
else:
    encoding = st.selectbox("CSV text encoding", ["utf-8", "cp1252", "latin-1"])
    try:
        header = read_header(file, encoding)
    except Exception as e:
        st.error(f"Could not read the file: {e}")
        st.stop()
    st.caption(f"Found {len(header)} columns: {', '.join(header)}")
    c1, c2 = st.columns(2)
    dataset_id = c1.text_input("Dataset ID (letters, numbers, _ or -)", value="my_dataset")
    dataset_name = c2.text_input("Dataset name", value="My dataset")
    chosen = {}
    cols = st.columns(4)
    for i, internal in enumerate(INTERNAL_COLUMNS):
        guess = next((h for h in header if re.sub(r"[\W_]", "", h).lower() == internal.replace("_", "")), None)
        opts = [CHOOSE if internal in MUST_MAP else NOT_IN_FILE] + header
        chosen[internal] = cols[i % 4].selectbox(internal + (" *" if internal in MUST_MAP else ""), opts,
                                                 index=opts.index(guess) if guess else 0, key=f"map_{internal}")
    mapped = {k: v for k, v in chosen.items() if v not in (CHOOSE, NOT_IN_FILE)}
    ext = file.name.rsplit(".", 1)[-1].lower()
    config = {
        "dataset_id": dataset_id.strip(), "dataset_name": dataset_name.strip(),
        "description": "Custom mapping created in the web app.",
        "supported_formats": [ext], "encoding": encoding,
        "required_source_columns": list(mapped.values()), "column_mapping": mapped,
        "unavailable_internal_columns": [k for k, v in chosen.items() if v == NOT_IN_FILE],
        "preserve_unmapped_columns": True,
    }
    problem = None
    if CHOOSE in chosen.values():
        problem = "Map the columns marked * (they are required)."
    else:
        try:
            validate_mapping_config(config)
            if not re.fullmatch(r"[A-Za-z0-9_-]+", config["dataset_id"]):
                problem = "Dataset ID may contain only letters, numbers, _ and -."
            elif config["dataset_id"] in mappings:
                problem = f"Dataset ID '{config['dataset_id']}' already exists. Pick another one."
        except ConfigurationError as e:
            problem = str(e)
    if problem:
        st.warning(problem)
    else:
        ready = True
        if st.button("Save mapping only"):
            path = save_mapping_config(config, output_dir=MAPPINGS)
            st.success(f"Saved {path.name}")

with st.expander("Demo: simulate a failure to show retries"):
    fail_task = st.selectbox("Make this task fail", ["(none)"] + TASKS)
    fail_attempts = st.number_input("Failing attempts (1 = retry succeeds, 99 = run ends FAILED)", 1, 99, 1)

if st.button("▶ Upload and run pipeline", type="primary", disabled=not ready):
    run_id = datetime.now().strftime("%Y%m%dT%H%M%S")
    safe_name = re.sub(r"[^A-Za-z0-9._-]+", "_", file.name)
    source_file = f"{run_id}_{safe_name}"  # unique name inside data/landing/
    try:
        if mode == "Create a custom mapping":
            save_mapping_config(config, output_dir=MAPPINGS)
        LANDING.mkdir(parents=True, exist_ok=True)
        (LANDING / source_file).write_bytes(file.getbuffer())
        conf = {"dataset_id": config["dataset_id"], "source_file": source_file, "run_id": run_id}
        if fail_task != "(none)":
            conf.update(simulate_failure_task=fail_task, simulate_failure_attempts=int(fail_attempts))
        dag_run_id = af.make_dag_run_id(run_id)
        af.trigger(dag_run_id, conf)
        st.session_state["active_run"] = (run_id, dag_run_id)
    except Exception as e:
        st.error(f"Could not start the pipeline: {e}")

active = st.session_state.get("active_run")
if active:
    st.divider()
    st.subheader(f"Live status · run {active[0]}")

    @st.fragment(run_every=3)
    def live_status(dag_run_id):
        try:
            dr, tis = af.get_dag_run(dag_run_id), {t["task_id"]: t for t in af.task_instances(dag_run_id)}
        except Exception as e:
            st.warning(f"Waiting for Airflow… ({e})")
            return
        st.markdown(f"Overall: {ICON.get(dr['state'], '⚪')} **{dr['state']}**")
        for t in TASKS:
            ti = tis.get(t, {})
            tries = f" (try {ti['try_number']})" if (ti.get("try_number") or 0) > 1 else ""
            st.write(f"{ICON.get(ti.get('state'), '⚪')} `{t}` {ti.get('state') or 'waiting'}{tries}")
        if dr["state"] == "success":
            st.success("Done! Pick this Run ID in the sidebar to see the results.")

    live_status(active[1])
