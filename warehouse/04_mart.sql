-- Step 4: mart views (summaries for dashboards)
-- Every view has run_id, so the app can filter to one run (Rule 12).
-- is_outlier / is_guest are kept as columns so the UI toggles can filter them (Rule 14).

CREATE OR REPLACE VIEW mart.v_sales_monthly AS
SELECT f.run_id,
       d.year,
       d.month,
       f.is_outlier,
       COUNT(DISTINCT f.invoice_no) AS orders,
       SUM(f.quantity)              AS units,
       SUM(f.line_revenue)          AS revenue
FROM dw.fact_sales f
JOIN dw.dim_date d ON d.date_key = f.date_key
GROUP BY f.run_id, d.year, d.month, f.is_outlier;

CREATE OR REPLACE VIEW mart.v_product_top AS
SELECT f.run_id,
       p.stock_code,
       p.description,
       f.is_outlier,
       SUM(f.quantity)     AS units,
       SUM(f.line_revenue) AS revenue
FROM dw.fact_sales f
JOIN dw.dim_product p ON p.product_key = f.product_key
GROUP BY f.run_id, p.stock_code, p.description, f.is_outlier;

CREATE OR REPLACE VIEW mart.v_customer_summary AS
SELECT f.run_id,
       c.customer_key,
       c.customer_id,
       f.is_guest,
       COUNT(DISTINCT f.invoice_no) AS orders,
       SUM(f.quantity)              AS units,
       SUM(f.line_revenue)          AS revenue
FROM dw.fact_sales f
JOIN dw.dim_customer c ON c.customer_key = f.customer_key
GROUP BY f.run_id, c.customer_key, c.customer_id, f.is_guest;

CREATE OR REPLACE VIEW mart.v_country_summary AS
SELECT f.run_id,
       co.country_name,
       f.is_outlier,
       COUNT(DISTINCT f.invoice_no) AS orders,
       SUM(f.quantity)              AS units,
       SUM(f.line_revenue)          AS revenue
FROM dw.fact_sales f
JOIN dw.dim_country co ON co.country_key = f.country_key
GROUP BY f.run_id, co.country_name, f.is_outlier;
