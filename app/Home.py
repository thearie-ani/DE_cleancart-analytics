
import streamlit as st

st.set_page_config(
    page_title="CleanCart Analytics",
    page_icon="🛒",
    layout="wide",
)

from components.auth_ui import admin_panel, require_login
from components.data import run_counts, warehouse_fact_rows
from components.permissions import has_permission
from components.sidebar import run_selector
from components.ui import fmt, recon_badge


user = require_login()
dataset, run_id = run_selector()

st.title("CleanCart Analytics")
st.caption("Raw sales files in, trusted dashboards out.")

st.subheader("Pipeline at a glance")

if not run_id:
    st.info("No pipeline run yet.")
    counts = {}
    fact = None
else:
    counts = run_counts(run_id)
    fact = warehouse_fact_rows(run_id)

    st.caption(f"Dataset: {dataset} | Run: {run_id}")

stages = [
    ("1 · Ingest", "📥", fmt(counts.get("raw")), "rows received"),
    ("2 · Raw", "🗄️", fmt(counts.get("raw")), "rows archived"),
    ("3 · Transform", "⚙️", fmt(counts.get("kept")), "rows kept"),
    ("4 · Warehouse", "🏛️", fmt(fact), "fact table rows"),
    ("5 · Dashboards", "📊", "Ready" if fact else "–", "explore results"),
]

cols = st.columns([4, 1, 4, 1, 4, 1, 4, 1, 4])

for i, (heading, icon, value, description) in enumerate(stages):
    with cols[i * 2].container(border=True):
        st.markdown(f"#### {icon} {heading}")
        st.metric(description, value)

        if i == 2 and counts:
            st.caption(
                f"Returns: {fmt(counts.get('returns'))} | "
                f"Fees: {fmt(counts.get('fees'))} | "
                f"Rejected: {fmt(counts.get('rejected'))}"
            )

    if i < 4:
        cols[i * 2 + 1].markdown(
            "<h2 style='text-align:center;margin-top:3rem'>➜</h2>",
            unsafe_allow_html=True,
        )

if counts:
    recon_badge(counts)

st.divider()

st.subheader("Your account")

st.write(f"Username: **{user['username']}**")
st.write(f"Role: **{user['role']}**")

if user["role"] == "ADMIN":
    st.success("You have full administrative access.")
elif user["role"] == "OPERATOR":
    st.info("You can upload datasets and operate ETL pipelines.")
else:
    st.info("You have read-only access to dashboards and reports.")

with st.expander("Plain-English glossary"):
    st.markdown("""
- **Pipeline:** Automatic steps that turn raw files into clean data.
- **Run ID:** An identifier for one pipeline execution.
- **Raw:** The original uploaded data.
- **Kept:** Valid sales used in analysis.
- **Separated:** Returns and fees stored separately.
- **Rejected:** Rows that fail validation.
- **Reconciliation:** Checks that Raw = Kept + Separated + Rejected.
- **Star schema:** Warehouse structure with fact and dimension tables.
""")

if has_permission(user, "manage_users"):
    st.divider()
    with st.expander("Admin: user management"):
        admin_panel()
