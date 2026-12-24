import streamlit as st
from components.auth_ui import admin_panel, can, require_login
from components.data import run_counts, warehouse_fact_rows
from components.sidebar import run_selector
from components.ui import fmt, recon_badge

st.set_page_config(page_title="CleanCart Analytics", page_icon="🛒", layout="wide")

user = require_login()
dataset, run_id = run_selector()

st.title("🛒 CleanCart Analytics")
st.caption("Raw sales files in, trusted dashboards out.")

st.subheader("Pipeline at a glance")
if not run_id:
    st.info("No pipeline run yet.")
    c = {}
    fact = None
else:
    c = run_counts(run_id)
    fact = warehouse_fact_rows(run_id)
    st.caption(f"Dataset **{dataset}** · Run **{run_id}**")

stages = [
    ("1 · Ingest", "📥", fmt(c.get("raw")), "rows received"),
    ("2 · Raw", "🗄️", fmt(c.get("raw")), "rows archived, untouched"),
    ("3 · Transform", "⚙️", fmt(c.get("kept")), "rows kept"),
    ("4 · Warehouse", "🏛️", fmt(fact), "rows in fact table"),
    ("5 · Dashboards", "📊", "Ready" if fact else "–", "explore the results"),
]
cols = st.columns([4, 1, 4, 1, 4, 1, 4, 1, 4])
for i, (title, icon, big, small) in enumerate(stages):
    with cols[i * 2].container(border=True):
        st.markdown(f"#### {icon} {title}")
        st.metric(small, big)
        if i == 2 and c:
            st.caption(f"↩ returns {fmt(c.get('returns'))} · 💲 fees {fmt(c.get('fees'))} · "
                       f"🚫 rejected {fmt(c.get('rejected'))}")
    if i < 4:
        cols[i * 2 + 1].markdown("<h2 style='text-align:center;margin-top:3rem'>➜</h2>", unsafe_allow_html=True)

if c:
    recon_badge(c)

with st.expander("📖 Plain-English glossary"):
    st.markdown("""
- **Pipeline**: the automatic chain of steps that turns a messy file into clean, trusted numbers.
- **Run ID**: the name (a timestamp) of one pipeline run. Pick one in the sidebar so results never mix.
- **Raw**: an untouched copy of the uploaded file. We never change it, so we can always start again.
- **Kept**: valid sales that are used in the dashboards.
- **Separated (Return / Fee)**: cancellations/returns and non-product lines (postage, bank charges). Not lost, just kept apart.
- **Rejected**: rows with a real problem (exact duplicates, missing keys or dates, price of 0 or less).
- **GUEST**: a sale with no customer ID. We keep the revenue and label the customer as Guest.
- **Outlier**: an unusually large order. It stays in the data but is flagged, so you can hide it in charts.
- **Reconciliation**: the check that Raw = Kept + Separated + Rejected, so no row goes missing.
- **Star schema / Warehouse**: the clean data arranged for fast reporting (one sales table + date, product, customer, country tables).
- **SHA-256**: a fingerprint of the file. If one character changes, the fingerprint changes.
""")

if can(user, "manage_users"):
    with st.expander("🛠️ Admin: user management"):
        admin_panel(user)
