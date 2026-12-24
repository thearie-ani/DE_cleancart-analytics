import plotly.express as px
import streamlit as st
from components.auth_ui import require_login, require_permission
from components.data import q, run_counts
from components.sidebar import run_selector
from components.ui import fmt, recon_badge

st.set_page_config(page_title="Warehouse & Dashboards", page_icon="📊", layout="wide")

user = require_login()
require_permission(user, "view_dashboards")
dataset, run_id = run_selector()

st.title("📊 Warehouse & Dashboards")
if not run_id:
    st.info("Select a run in the sidebar.")
    st.stop()
summary_only = user["role"] == "VIEWER"

# ---- reconciliation + star schema
recon_badge(run_counts(run_id))
try:
    tables = {"fact_sales (this run)": q("SELECT COUNT(*) AS n FROM dw.fact_sales WHERE run_id = %(r)s", r=run_id)["n"][0]}
    for t in ["dim_date", "dim_product", "dim_customer", "dim_country"]:
        tables[t] = q(f"SELECT COUNT(*) AS n FROM dw.{t}")["n"][0]
except Exception as e:
    st.error(f"Warehouse not reachable or not loaded yet: {e}")
    st.stop()
if tables["fact_sales (this run)"] == 0:
    st.info("This run has no rows in the warehouse yet (it may still be running, or it failed).")
    st.stop()
with st.expander("⭐ Star schema row counts", expanded=True):
    for col, (name, n) in zip(st.columns(5), tables.items()):
        col.metric(name, fmt(int(n)))

# ---- KPIs
kpi = q("""SELECT COALESCE(SUM(line_revenue), 0) AS revenue, COUNT(DISTINCT invoice_no) AS invoices,
                  COUNT(DISTINCT customer_key) FILTER (WHERE customer_key <> 0) AS customers,
                  COUNT(DISTINCT product_key) AS products
           FROM dw.fact_sales WHERE run_id = %(r)s""", r=run_id).iloc[0]
a, b, c_, d = st.columns(4)
a.metric("Revenue", f"{float(kpi['revenue']):,.0f}")
b.metric("Invoices", fmt(int(kpi["invoices"])))
c_.metric("Identified customers", fmt(int(kpi["customers"])))
d.metric("Products sold", fmt(int(kpi["products"])))


def sales_charts():
    m = q("""SELECT year, month, SUM(revenue) AS revenue, SUM(units) AS units
             FROM mart.v_sales_monthly WHERE run_id = %(r)s GROUP BY year, month ORDER BY year, month""", r=run_id)
    m["month_label"] = m["year"].astype(int).astype(str) + "-" + m["month"].astype(int).astype(str).str.zfill(2)
    st.plotly_chart(px.line(m, x="month_label", y="revenue", markers=True, title="Monthly revenue"))
    st.plotly_chart(px.bar(m, x="month_label", y="units", title="Units sold per month"))


if summary_only:
    st.subheader("Sales summary")
    sales_charts()
    st.info("🔒 Product, customer and country dashboards are available to Operator, Analyst and Admin roles.")
    st.stop()

t_sales, t_prod, t_cust, t_ctry = st.tabs(["Sales", "Products", "Customers", "Countries"])

with t_sales:
    sales_charts()

with t_prod:
    n = st.slider("Top N products", 5, 30, 10)
    p = q("""SELECT stock_code, description, SUM(revenue) AS revenue, SUM(units) AS units
             FROM mart.v_product_top WHERE run_id = %(r)s
             GROUP BY stock_code, description ORDER BY revenue DESC LIMIT %(n)s""", r=run_id, n=n)
    p["label"] = p["stock_code"].astype(str) + " · " + p["description"].fillna("").str[:30]
    st.plotly_chart(px.bar(p, x="revenue", y="label", orientation="h", title=f"Top {n} products by revenue")
                    .update_yaxes(autorange="reversed"))
    st.dataframe(p.drop(columns="label"), hide_index=True)

with t_cust:
    guest = st.toggle("Include GUEST (no customer ID)", value=False)
    cu = q("""SELECT customer_id, SUM(revenue) AS revenue, SUM(orders) AS orders
              FROM mart.v_customer_summary
              WHERE run_id = %(r)s AND (CAST(%(g)s AS boolean) OR NOT is_guest)
              GROUP BY customer_id ORDER BY revenue DESC LIMIT 15""", r=run_id, g=guest)
    cu["customer_id"] = cu["customer_id"].astype(str)
    st.plotly_chart(px.bar(cu, x="customer_id", y="revenue", title="Top 15 customers by revenue")
                    .update_xaxes(type="category"))
    st.dataframe(cu, hide_index=True)

with t_ctry:
    outliers = st.toggle("Include outliers (very large orders)", value=True)
    co = q("""SELECT country_name AS country, SUM(revenue) AS revenue, SUM(orders) AS orders
              FROM mart.v_country_summary
              WHERE run_id = %(r)s AND (CAST(%(o)s AS boolean) OR NOT is_outlier)
              GROUP BY country_name ORDER BY revenue DESC""", r=run_id, o=outliers)
    left, right = st.columns(2)
    left.plotly_chart(px.bar(co.head(10), x="country", y="revenue", title="Top 10 countries"))
    others = co.iloc[1:11] if len(co) > 1 else co
    right.plotly_chart(px.bar(others, x="country", y="revenue", title="Top 10 excluding the #1 market"))
    st.dataframe(co, hide_index=True)
