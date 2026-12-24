
import plotly.express as px
import streamlit as st

st.set_page_config(
    page_title="Warehouse & Dashboards",
    page_icon="📊",
    layout="wide",
)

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

st.caption(f"Dataset: {dataset} | Run: {run_id}")

recon_badge(run_counts(run_id))

try:
    tables = {
        "fact_sales (this run)": q(
            """
            SELECT COUNT(*) AS n
            FROM dw.fact_sales
            WHERE run_id = :r
            """,
            r=run_id,
        )["n"].iloc[0],

        **{
            table: q(
                f"SELECT COUNT(*) AS n FROM dw.{table}"
            )["n"].iloc[0]
            for table in [
                "dim_date",
                "dim_product",
                "dim_customer",
                "dim_country",
            ]
        },
    }

except Exception as exc:
    st.error(f"Warehouse not reachable or not loaded yet: {exc}")
    st.stop()


with st.expander("Star schema row counts", expanded=True):
    for col, (name, count) in zip(
        st.columns(5),
        tables.items(),
    ):
        col.metric(name, fmt(int(count)))


kpi = q(
    """
    SELECT
        COALESCE(SUM(f.line_revenue), 0) AS revenue,
        COUNT(DISTINCT f.invoice_no) AS invoices,
        COUNT(DISTINCT f.customer_key)
            FILTER (WHERE c.customer_id <> '0') AS customers,
        COUNT(DISTINCT f.product_key) AS products
    FROM dw.fact_sales f
    JOIN dw.dim_customer c
        ON c.customer_key = f.customer_key
    WHERE f.run_id = :r
    """,
    r=run_id,
).iloc[0]

a, b, c, d = st.columns(4)

a.metric("Revenue", f"{kpi['revenue']:,.0f}")
b.metric("Invoices", fmt(int(kpi["invoices"])))
c.metric("Identified customers", fmt(int(kpi["customers"])))
d.metric("Products sold", fmt(int(kpi["products"])))


MONTHLY = """
SELECT
    d.year,
    d.month,
    MAKE_DATE(d.year, d.month, 1) AS month_start,
    SUM(f.line_revenue) AS revenue,
    COUNT(DISTINCT f.invoice_no) AS invoices
FROM dw.fact_sales f
JOIN dw.dim_date d
    ON d.date_key = f.date_key
WHERE f.run_id = :r
GROUP BY 1, 2
ORDER BY 1, 2
"""


def sales_tab():
    monthly = q(MONTHLY, r=run_id)

    if monthly.empty:
        st.info("No sales records are available for this run.")
        return

    st.plotly_chart(
        px.line(
            monthly,
            x="month_start",
            y="revenue",
            markers=True,
            title="Monthly revenue",
        ),
        use_container_width=True,
    )

    st.plotly_chart(
        px.bar(
            monthly,
            x="month_start",
            y="invoices",
            title="Invoices per month",
        ),
        use_container_width=True,
    )


tab_sales, tab_products, tab_customers, tab_countries = st.tabs(
    ["Sales", "Products", "Customers", "Countries"]
)


with tab_sales:
    sales_tab()


with tab_products:
    top_n = st.slider(
        "Top N products",
        5,
        30,
        10,
    )

    products = q(
        """
        SELECT
            p.stock_code,
            p.description,
            SUM(f.line_revenue) AS revenue,
            SUM(f.quantity) AS units
        FROM dw.fact_sales f
        JOIN dw.dim_product p
            ON p.product_key = f.product_key
        WHERE f.run_id = :r
        GROUP BY 1, 2
        ORDER BY revenue DESC
        LIMIT :n
        """,
        r=run_id,
        n=top_n,
    )

    if not products.empty:
        products["label"] = (
            products["stock_code"].astype(str)
            + " · "
            + products["description"].fillna("").str[:30]
        )

        st.plotly_chart(
            px.bar(
                products,
                x="revenue",
                y="label",
                orientation="h",
                title=f"Top {top_n} products by revenue",
            ).update_yaxes(autorange="reversed"),
            use_container_width=True,
        )

        st.dataframe(
            products.drop(columns="label"),
            hide_index=True,
            use_container_width=True,
        )
    else:
        st.info("No product data available.")


with tab_customers:
    include_guests = st.toggle(
        "Include GUEST (no customer ID)",
        value=False,
    )

    customers = q(
        """
        SELECT
            c.customer_id,
            SUM(f.line_revenue) AS revenue,
            COUNT(DISTINCT f.invoice_no) AS invoices
        FROM dw.fact_sales f
        JOIN dw.dim_customer c
            ON c.customer_key = f.customer_key
        WHERE f.run_id = :r
          AND (
              CAST(:g AS boolean)
              OR c.customer_id <> '0'
          )
        GROUP BY 1
        ORDER BY revenue DESC
        LIMIT 15
        """,
        r=run_id,
        g=include_guests,
    )

    if not customers.empty:
        customers["customer"] = customers["customer_id"].apply(
            lambda value: (
                "GUEST" if value == "0" else str(value)
            )
        )

        st.plotly_chart(
            px.bar(
                customers,
                x="customer",
                y="revenue",
                title="Top 15 customers by revenue",
            ),
            use_container_width=True,
        )

        st.dataframe(
            customers.drop(columns="customer"),
            hide_index=True,
            use_container_width=True,
        )
    else:
        st.info("No customer data available.")


with tab_countries:
    include_outliers = st.toggle(
        "Include outliers (very large orders)",
        value=True,
    )

    countries = q(
        """
        SELECT
            k.country_name,
            SUM(f.line_revenue) AS revenue,
            COUNT(DISTINCT f.invoice_no) AS invoices
        FROM dw.fact_sales f
        JOIN dw.dim_country k
            ON k.country_key = f.country_key
        WHERE f.run_id = :r
          AND (
              CAST(:o AS boolean)
              OR NOT f.is_outlier
          )
        GROUP BY 1
        ORDER BY revenue DESC
        """,
        r=run_id,
        o=include_outliers,
    )

    if not countries.empty:
        left, right = st.columns(2)

        left.plotly_chart(
            px.bar(
                countries.head(10),
                x="country_name",
                y="revenue",
                title="Top 10 countries",
            ),
            use_container_width=True,
        )

        non_home = countries.iloc[1:]

        right.plotly_chart(
            px.bar(
                non_home.head(10),
                x="country_name",
                y="revenue",
                title="Other leading countries",
            ),
            use_container_width=True,
        )

        st.dataframe(
            countries,
            hide_index=True,
            use_container_width=True,
        )
    else:
        st.info("No country data available.")
