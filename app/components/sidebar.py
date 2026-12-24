import streamlit as st

from components.data import list_runs


def run_selector():
    """Shared Dataset + Run ID selector. Every page uses it so results from different runs never mix."""
    runs = list_runs()
    st.sidebar.subheader("Data selection")
    if runs.attrs.get("fallback"):
        st.sidebar.caption("⚠️ Database not reachable. Showing runs found on disk.")
    if runs.empty:
        st.sidebar.warning("No runs yet. An Operator/Admin can upload a file.")
        return None, None
    dataset = st.sidebar.selectbox("Dataset", sorted(runs["dataset"].astype(str).unique()), key="dataset")
    sub = runs[runs["dataset"].astype(str) == dataset]
    run_id = st.sidebar.selectbox("Run ID", sub["run_id"].astype(str).tolist(), key="run_id")
    if "status" in sub:
        st.sidebar.caption(f"Status: **{sub.loc[sub['run_id'].astype(str) == run_id, 'status'].iloc[0]}**")
    return dataset, run_id
