
import pandas as pd
import streamlit as st

st.set_page_config(
    page_title="Quality & Before/After",
    page_icon="🧹",
    layout="wide",
)

from components.auth_ui import require_login
from components.data import path_of, q, read_all, run_counts, trace
from components.permissions import has_permission
from components.sidebar import run_selector
from components.ui import fmt, recon_badge


user = require_login()
dataset, run_id = run_selector()

st.title("Quality & Before/After")

if not run_id:
    st.info("Select a run in the sidebar.")
    st.stop()

counts = run_counts(run_id)

columns = st.columns(5)

metrics = [
    ("Raw", "raw"),
    ("Kept", "kept"),
    ("Returns", "returns"),
    ("Fees", "fees"),
    ("Rejected", "rejected"),
]

for col, (label, key) in zip(columns, metrics):
    col.metric(label, fmt(counts.get(key)))

recon_badge(counts)

rejected = read_all(path_of(run_id, "rejected"))

reason_col = next(
    (
        col for col in [
            "reject_reason",
            "reason",
            "rule",
            "rejection_reason",
        ]
        if col in rejected.columns
    ),
    None,
)

tab_rules, tab_trace = st.tabs(
    ["Rule breakdown", "Before / After inspector"]
)

with tab_rules:
    st.markdown("**Why rows were rejected**")

    if reason_col:
        breakdown = (
            rejected[reason_col]
            .value_counts()
            .rename_axis("rule")
            .reset_index(name="rows")
        )

        st.bar_chart(
            breakdown,
            x="rule",
            y="rows",
        )

        st.dataframe(
            breakdown,
            hide_index=True,
        )
    else:
        st.info(
            "No rejected rows, or no reason column found."
        )

    st.markdown("**Quality checks**")

    try:
        checks = q(
            """
            SELECT *
            FROM audit.quality_checks
            WHERE run_id = :r
            """,
            r=run_id,
        )

        st.dataframe(
            checks,
            hide_index=True,
            use_container_width=True,
        )

    except Exception as exc:
        st.caption(
            f"Quality checks are not available yet: {type(exc).__name__}"
        )


with tab_trace:
    st.write(
        "Enter an invoice number to see what happened "
        "to its rows at each pipeline stage."
    )

    invoice = st.text_input(
        "Invoice number",
        placeholder="e.g. 536365",
    )

    if reason_col and not rejected.empty:
        st.caption("You can also inspect rejected rows by rule.")

        rules = [
            "—"
        ] + sorted(
            rejected[reason_col].dropna().astype(str).unique().tolist()
        )

        selected_rule = st.selectbox("Rule", rules)

        if selected_rule != "—":
            st.dataframe(
                rejected[
                    rejected[reason_col].astype(str) == selected_rule
                ].head(20),
                use_container_width=True,
            )

    if invoice.strip():
        stages = [
            ("Before: raw", "raw"),
            ("After: kept", "kept"),
            ("After: separated", "separated"),
            ("After: rejected", "rejected"),
        ]

        for label, kind in stages:
            result = trace(
                run_id,
                kind,
                invoice.strip(),
            )

            st.markdown(
                f"**{label}** · {len(result)} row(s)"
            )

            if not result.empty:
                st.dataframe(
                    result,
                    use_container_width=True,
                )


if has_permission(user, "download_rejected"):
    st.divider()
    st.subheader("Download rejected data")

    if rejected.empty:
        st.info("Nothing to download.")
    else:
        st.write(f"{len(rejected):,} rejected rows.")

        st.download_button(
            "Download Rejected CSV",
            rejected.to_csv(index=False).encode("utf-8"),
            file_name=f"rejected_{run_id}.csv",
            mime="text/csv",
        )
