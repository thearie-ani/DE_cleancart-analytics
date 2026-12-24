import pandas as pd
import streamlit as st
from components.auth_ui import can, require_login, require_permission
from components.data import load_rejected, path_of, q, read_json, run_counts, trace
from components.sidebar import run_selector
from components.ui import fmt, recon_badge

st.set_page_config(page_title="Quality & Before/After", page_icon="🧹", layout="wide")

user = require_login()
require_permission(user, "view_quality")
dataset, run_id = run_selector()

st.title("🧹 Quality & Before/After")
if not run_id:
    st.info("Select a run in the sidebar.")
    st.stop()

c = run_counts(run_id)
for col, (label, key) in zip(st.columns(5), [("Raw", "raw"), ("Kept", "kept"), ("Returns", "returns"),
                                             ("Fees", "fees"), ("Rejected", "rejected")]):
    col.metric(label, fmt(c[key]))
recon_badge(c)

rejected = load_rejected(run_id)
reason_col = next((x for x in ["rejection_reason", "reason"] if x in rejected.columns), None)

tab_rules, tab_ba, tab_trace, tab_dl = st.tabs(
    ["Rule breakdown", "Before / After by rule", "Trace an invoice", "Download rejected"])

with tab_rules:
    st.markdown("**Why rows were rejected**")
    if reason_col:
        breakdown = rejected[reason_col].value_counts().rename_axis("rule").reset_index(name="rows")
        st.bar_chart(breakdown, x="rule", y="rows")
        st.dataframe(breakdown, hide_index=True)
    else:
        st.info("No rejected rows, or no reason column found.")
    st.markdown("**Quality checks**")
    try:
        checks = q("SELECT check_name, expected_value, actual_value, passed, details "
                   "FROM audit.quality_checks WHERE run_id = %(r)s ORDER BY check_id", r=run_id)
        checks.insert(0, "result", checks.pop("passed").map({True: "✅ pass", False: "❌ fail"}))
        st.dataframe(checks, hide_index=True)
    except Exception as e:
        st.caption(f"Quality checks not available yet ({type(e).__name__}).")

with tab_ba:
    samples = read_json(path_of(run_id, "samples"))
    rules = [k for k in samples if k != "metadata"]
    if not rules:
        st.info("No before/after samples found for this run (samples.json is written by the Spark step).")
    else:
        rule = st.selectbox("Cleaning rule", rules)
        left, right = st.columns(2)
        left.markdown("**Before** (as in the source file)")
        left.dataframe(pd.DataFrame(samples[rule].get("before", [])))
        right.markdown("**After** (what the pipeline decided)")
        right.dataframe(pd.DataFrame(samples[rule].get("after", [])))
        if samples.get("metadata"):
            with st.expander("Cleaning parameters"):
                st.json(samples["metadata"])

with tab_trace:
    st.write("Type an invoice number to see what happened to its rows at each stage.")
    inv = st.text_input("Invoice number", placeholder="e.g. 536365 or C536379")
    if inv.strip():
        for label, kind in [("Before: raw", "raw"), ("After: kept", "kept"),
                            ("After: separated (returns/fees)", "separated"), ("After: rejected", "rejected")]:
            df = trace(run_id, kind, inv.strip())
            st.markdown(f"**{label}** · {len(df)} row(s)")
            if not df.empty:
                st.dataframe(df)

with tab_dl:
    if not can(user, "download_rejected"):
        st.info("Your role cannot download rejected rows.")
    elif rejected.empty:
        st.info("Nothing to download: no rejected rows.")
    else:
        st.write(f"{len(rejected):,} rejected rows.")
        st.download_button("⬇ Download Rejected CSV", rejected.to_csv(index=False).encode("utf-8"),
                           file_name=f"rejected_{run_id}.csv", mime="text/csv")
