
"""Shared dataset and run selector."""

import streamlit as st

from components.data import list_runs


def run_selector():
    runs = list_runs()

    st.sidebar.subheader("Data selection")

    if runs.empty:
        st.sidebar.warning("No pipeline runs are available yet.")
        return None, None

    datasets = sorted(runs["dataset"].dropna().astype(str).unique())

    if not datasets:
        st.sidebar.warning("No datasets found.")
        return None, None

    dataset = st.sidebar.selectbox(
        "Dataset",
        datasets,
        key="dataset_selector",
    )

    filtered = runs[
        runs["dataset"].astype(str) == dataset
    ].copy()

    if filtered.empty:
        return dataset, None

    ids = filtered["run_id"].astype(str).tolist()

    run_id = st.sidebar.selectbox(
        "Run ID",
        ids,
        key="run_selector",
    )

    return dataset, run_id
