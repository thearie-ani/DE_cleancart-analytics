import streamlit as st


def fmt(n):
    return "–" if n is None else f"{n:,}"


def recon_badge(c: dict):
    if c["reconciled"] is None:
        st.warning("Reconciliation not available yet (counts or processed files not found for this run).")
    elif c["reconciled"]:
        st.success(f"✅ Reconciled: Raw {fmt(c['raw'])} = Kept {fmt(c['kept'])} + Returns {fmt(c['returns'])} "
                   f"+ Fees {fmt(c['fees'])} + Rejected {fmt(c['rejected'])}")
    else:
        st.error(f"❌ NOT reconciled: {fmt(abs(c['diff']))} rows "
                 f"{'missing' if c['diff'] > 0 else 'extra'} (Raw {fmt(c['raw'])})")
