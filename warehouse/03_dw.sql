-- Step 3: Star schema (4 dimensions + 1 fact)
-- Dimensions are SHARED across runs. Only fact_sales is deleted per run_id.

CREATE TABLE IF NOT EXISTS dw.dim_date (
    date_key    INT PRIMARY KEY,            -- YYYYMMDD, e.g. 20101201
    full_date   DATE     NOT NULL UNIQUE,
    year        SMALLINT NOT NULL,
    quarter     SMALLINT NOT NULL,
    month       SMALLINT NOT NULL,
    month_name  VARCHAR(10) NOT NULL,
    day         SMALLINT NOT NULL,
    day_of_week SMALLINT NOT NULL           -- 1=Mon ... 7=Sun
);

CREATE TABLE IF NOT EXISTS dw.dim_product (
    product_key SERIAL PRIMARY KEY,
    dataset_id  VARCHAR(64) NOT NULL,
    stock_code  VARCHAR(64) NOT NULL,
    description TEXT,
    UNIQUE (dataset_id, stock_code)
);

CREATE TABLE IF NOT EXISTS dw.dim_customer (
    customer_key SERIAL PRIMARY KEY,        -- 0 is reserved for GUEST
    dataset_id   VARCHAR(64) NOT NULL,
    customer_id  VARCHAR(64) NOT NULL,
    customer_name VARCHAR(100),
    UNIQUE (dataset_id, customer_id)
);

CREATE TABLE IF NOT EXISTS dw.dim_country (
    country_key  SERIAL PRIMARY KEY,
    country_name VARCHAR(100) NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS dw.fact_sales (
    sales_id     BIGSERIAL PRIMARY KEY,
    run_id       VARCHAR(64) NOT NULL REFERENCES audit.etl_runs(run_id) ON DELETE CASCADE,
    date_key     INT    NOT NULL REFERENCES dw.dim_date(date_key),
    product_key  INT    NOT NULL REFERENCES dw.dim_product(product_key),
    customer_key INT    NOT NULL REFERENCES dw.dim_customer(customer_key),
    country_key  INT    NOT NULL REFERENCES dw.dim_country(country_key),
    invoice_no   VARCHAR(64) NOT NULL,
    invoice_ts   TIMESTAMP   NOT NULL,
    quantity     INT          NOT NULL,
    unit_price   NUMERIC(12,4) NOT NULL,
    line_revenue NUMERIC(14,2) NOT NULL,
    is_guest     BOOLEAN NOT NULL DEFAULT FALSE,
    is_outlier   BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE INDEX IF NOT EXISTS ix_fact_run      ON dw.fact_sales(run_id);
CREATE INDEX IF NOT EXISTS ix_fact_date     ON dw.fact_sales(date_key);
CREATE INDEX IF NOT EXISTS ix_fact_product  ON dw.fact_sales(product_key);
CREATE INDEX IF NOT EXISTS ix_fact_customer ON dw.fact_sales(customer_key);
CREATE INDEX IF NOT EXISTS ix_fact_country  ON dw.fact_sales(country_key);

-- Reserved GUEST customer (key 0) for rows with missing CustomerID
INSERT INTO dw.dim_customer (customer_key, dataset_id, customer_id, customer_name)
VALUES (0, 'ALL', 'GUEST', 'GUEST')
ON CONFLICT (customer_key) DO NOTHING;
