import streamlit as st

from components.data import list_runs


def run_selector():
    """Shared Dataset + Run ID selector. Every page uses it so results from different runs never mix."""
    runs = list_runs()
    st.sidebar.subheader("Data selection")
    if runs.empty:
        st.sidebar.warning("No runs yet. An Operator/Admin can upload a file.")
        return None, None
    dataset = st.sidebar.selectbox("Dataset", sorted(runs["dataset"].astype(str).unique()), key="dataset")
    ids = runs.loc[runs["dataset"].astype(str) == dataset, "run_id"].astype(str).tolist()
    run_id = st.sidebar.selectbox("Run ID", ids, key="run_id")
    return dataset, run_id
