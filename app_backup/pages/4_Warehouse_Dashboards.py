import plotly.express as px
import streamlit as st

st.set_page_config(page_title="Warehouse & Dashboards", page_icon="ðŸ“Š", layout="wide")

from components.auth_ui import require_login
from components.data import q, run_counts
from components.sidebar import run_selector
from components.ui import fmt, recon_badge

user = require_login()
dataset, run_id = run_selector()

st.title("Warehouse & Dashboards")
if not run_id:
    st.info("Select a run in the sidebar.")
    st.stop()
summary_only = user["role"] == "VIEWER"

# ---- star schema + reconciliation
recon_badge(run_counts(run_id))
try:
    tables = {
        "fact_sales (this run)": q("SELECT COUNT(*) n FROM dw.fact_sales WHERE run_id = :r", r=run_id)["n"][0],
        **{t: q(f"SELECT COUNT(*) n FROM dw.{t}")["n"][0]
           for t in ["dim_date", "dim_product", "dim_customer", "dim_country"]},
    }
except Exception as e:
    st.error(f"Warehouse not reachable or not loaded yet: {e}")
    st.stop()
with st.expander(" Star schema row counts", expanded=True):
    for col, (name, n) in zip(st.columns(5), tables.items()):
        col.metric(name, fmt(int(n)))

# ---- KPIs
kpi = q("""SELECT COALESCE(SUM(f.line_revenue),0) revenue, COUNT(DISTINCT f.invoice_no) invoices,
                  COUNT(DISTINCT f.customer_key) FILTER (WHERE c.customer_id <> '0') customers,
                  COUNT(DISTINCT f.product_key) products
           FROM dw.fact_sales f JOIN dw.dim_customer c ON c.customer_key = f.customer_key
           WHERE f.run_id = :r""", r=run_id).iloc[0]
a, b, c_, d = st.columns(4)
a.metric("Revenue", f"{kpi['revenue']:,.0f}")
b.metric("Invoices", fmt(int(kpi["invoices"])))
c_.metric("Identified customers", fmt(int(kpi["customers"])))
d.metric("Products sold", fmt(int(kpi["products"])))

MONTHLY = """SELECT d.year, d.month, MAKE_DATE(d.year, d.month, 1) AS month_start,
                    SUM(f.line_revenue) revenue, COUNT(DISTINCT f.invoice_no) invoices
             FROM dw.fact_sales f JOIN dw.dim_date d ON d.date_key = f.date_key
             WHERE f.run_id = :r GROUP BY 1, 2 ORDER BY 1, 2"""


def sales_tab():
    m = q(MONTHLY, r=run_id)
    st.plotly_chart(px.line(m, x="month_start", y="revenue", markers=True, title="Monthly revenue"))
    st.plotly_chart(px.bar(m, x="month_start", y="invoices", title="Invoices per month"))


if summary_only:
    st.subheader("Sales summary")
    sales_tab()
    st.info(" Product, customer and country dashboards are available to Operator, Analyst and Admin roles.")
    st.stop()

t_sales, t_prod, t_cust, t_ctry = st.tabs(["Sales", "Products", "Customers", "Countries"])

with t_sales:
    sales_tab()

with t_prod:
    n = st.slider("Top N products", 5, 30, 10)
    p = q("""SELECT p.stock_code, p.description, SUM(f.line_revenue) revenue, SUM(f.quantity) units
             FROM dw.fact_sales f JOIN dw.dim_product p ON p.product_key = f.product_key
             WHERE f.run_id = :r GROUP BY 1, 2 ORDER BY revenue DESC LIMIT :n""", r=run_id, n=n)
    p["label"] = p["stock_code"].astype(str) + " Â· " + p["description"].fillna("").str[:30]
    st.plotly_chart(px.bar(p, x="revenue", y="label", orientation="h", title=f"Top {n} products by revenue")
                    .update_yaxes(autorange="reversed"))
    st.dataframe(p.drop(columns="label"), hide_index=True)

with t_cust:
    guest = st.toggle("Include GUEST (no customer ID)", value=False)
    cu = q("""SELECT c.customer_id, SUM(f.line_revenue) revenue, COUNT(DISTINCT f.invoice_no) invoices
              FROM dw.fact_sales f JOIN dw.dim_customer c ON c.customer_key = f.customer_key
              WHERE f.run_id = :r AND (CAST(:g AS boolean) OR c.customer_id <> '0')
              GROUP BY 1 ORDER BY revenue DESC LIMIT 15""", r=run_id, g=guest)
    cu["customer"] = cu["customer_id"].apply(lambda x: "GUEST" if x == "0" else str(x))
    st.plotly_chart(px.bar(cu, x="customer", y="revenue", title="Top 15 customers by revenue"))
    st.dataframe(cu.drop(columns="customer"), hide_index=True)

with t_ctry:
    out = st.toggle("Include outliers (very large orders)", value=True)
    co = q("""SELECT k.country_name, SUM(f.line_revenue) revenue, COUNT(DISTINCT f.invoice_no) invoices
              FROM dw.fact_sales f JOIN dw.dim_country k ON k.country_key = f.country_key
              WHERE f.run_id = :r AND (CAST(:o AS boolean) OR NOT f.is_outlier)
              GROUP BY 1 ORDER BY revenue DESC""", r=run_id, o=out)
    left, right = st.columns(2)
    left.plotly_chart(px.bar(co.head(10), x="country_name", y="revenue", title="Top 10 countries"))
    non_home = co[co["country_name"] != co.iloc[0]["country_name"]] if len(co) else co
    right.plotly_chart(px.bar(non_home.head(10), x="country_name", y="revenue",
                              title="Top 10 excluding the #1 market"))
    st.dataframe(co, hide_index=True)
