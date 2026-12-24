import pandas as pd
import streamlit as st

st.set_page_config(page_title="Quality & Before/After", page_icon="🧹", layout="wide")

from components.auth_ui import require_login, require_role
from components.config import STAFF
from components.data import path_of, q, read_all, run_counts, trace
from components.sidebar import run_selector
from components.ui import fmt, recon_badge

user = require_login()
require_role(user, STAFF)
dataset, run_id = run_selector()

st.title("🧹 Quality & Before/After")
if not run_id:
    st.info("Select a run in the sidebar.")
    st.stop()

c = run_counts(run_id)
k = st.columns(5)
for col, (label, key) in zip(k, [("Raw", "raw"), ("Kept", "kept"), ("Returns", "returns"),
                                 ("Fees", "fees"), ("Rejected", "rejected")]):
    col.metric(label, fmt(c[key]))
recon_badge(c)

rejected = read_all(path_of(run_id, "rejected"))
reason_col = next((x for x in ["reject_reason", "reason", "rule", "rejection_reason"]
                   if x in rejected.columns), None)

tab_rules, tab_trace, tab_dl = st.tabs(["Rule breakdown", "Before / After inspector", "Download rejected"])

with tab_rules:
    st.markdown("**Why rows were rejected**")
    if reason_col:
        br = rejected[reason_col].value_counts().rename_axis("rule").reset_index(name="rows")
        st.bar_chart(br, x="rule", y="rows")
        st.dataframe(br, hide_index=True)
    else:
        st.info("No rejected rows, or no reason column in rejected.parquet.")
    st.markdown("**Quality checks**")
    try:
        st.dataframe(q("SELECT * FROM audit.quality_checks WHERE run_id = :r", r=run_id), hide_index=True)
    except Exception as e:
        st.caption(f"audit.quality_checks not available yet ({type(e).__name__}).")

with tab_trace:
    st.write("Type an invoice number to see what happened to its rows at each stage.")
    inv = st.text_input("Invoice number", placeholder="e.g. 536365 or C536379")
    if reason_col and not rejected.empty:
        st.caption("Tip: sample rejected rows by rule")
        rule = st.selectbox("Rule", ["—"] + sorted(rejected[reason_col].dropna().unique().tolist()))
        if rule != "—":
            st.dataframe(rejected[rejected[reason_col] == rule].head(20))
    if inv.strip():
        for label, kind in [("Before: raw", "raw"), ("After: kept", "kept"),
                            ("After: separated (returns/fees)", "separated"), ("After: rejected", "rejected")]:
            df = trace(run_id, kind, inv.strip())
            st.markdown(f"**{label}** · {len(df)} row(s)")
            if not df.empty:
                st.dataframe(df)

with tab_dl:
    if rejected.empty:
        st.info("Nothing to download: no rejected rows.")
    else:
        st.write(f"{len(rejected):,} rejected rows.")
        st.download_button("⬇ Download Rejected CSV", rejected.to_csv(index=False).encode("utf-8"),
                           file_name=f"rejected_{run_id}.csv", mime="text/csv")
