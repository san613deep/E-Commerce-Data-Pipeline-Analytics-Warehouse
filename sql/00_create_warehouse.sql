-- E-Commerce Data Pipeline: initial warehouse table definitions
-- Run once against ecommerce_dw before triggering the ecommerce_etl DAG.

CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS analytics;

-- Staging tables: preserve source rows, including intentionally injected anomalies.
-- Column order must match the CSV headers because the DAG uses COPY without a column list.
CREATE TABLE IF NOT EXISTS staging.stg_customers (
    customer_id   INTEGER,
    customer_name TEXT,
    city          TEXT,
    state         TEXT,
    country       TEXT,
    signup_date   DATE
);

CREATE TABLE IF NOT EXISTS staging.stg_products (
    product_id   INTEGER,
    product_name TEXT,
    category     TEXT,
    price        NUMERIC(12,2)
);

CREATE TABLE IF NOT EXISTS staging.stg_orders (
    order_id       INTEGER,
    customer_id    INTEGER,
    order_date     DATE,
    payment_method TEXT,
    order_status   TEXT
);

CREATE TABLE IF NOT EXISTS staging.stg_order_items (
    order_id   INTEGER,
    product_id INTEGER,
    quantity   INTEGER,
    unit_price NUMERIC(12,2)
);

-- Analytics dimensions.
CREATE TABLE IF NOT EXISTS analytics.dim_customer (
    customer_key  BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    customer_id   INTEGER NOT NULL UNIQUE,
    customer_name TEXT NOT NULL,
    city          TEXT NOT NULL,
    state         TEXT NOT NULL,
    country       TEXT NOT NULL,
    signup_date   DATE NOT NULL
);

CREATE TABLE IF NOT EXISTS analytics.dim_product (
    product_key  BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    product_id   INTEGER NOT NULL UNIQUE,
    product_name TEXT NOT NULL,
    category     TEXT NOT NULL,
    price        NUMERIC(12,2)
);

CREATE TABLE IF NOT EXISTS analytics.dim_date (
    date_key  INTEGER PRIMARY KEY,
    full_date DATE NOT NULL UNIQUE,
    year      INTEGER NOT NULL,
    quarter   INTEGER NOT NULL,
    month     INTEGER NOT NULL,
    month_name TEXT NOT NULL,
    week      INTEGER NOT NULL,
    day       INTEGER NOT NULL,
    day_name  TEXT NOT NULL
);

-- Sales fact table. Constraint names intentionally match the Airflow DAG,
-- which drops and recreates these foreign keys while rebuilding dimensions.
CREATE TABLE IF NOT EXISTS analytics.fact_sales (
    sales_key   BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    order_id    INTEGER NOT NULL,
    customer_key BIGINT NOT NULL,
    product_key  BIGINT NOT NULL,
    date_key     INTEGER NOT NULL,
    quantity     INTEGER NOT NULL,
    unit_price   NUMERIC(12,2) NOT NULL,
    sales_amount NUMERIC(14,2) NOT NULL,
    CONSTRAINT fk_fact_customer FOREIGN KEY (customer_key)
        REFERENCES analytics.dim_customer(customer_key),
    CONSTRAINT fk_fact_product FOREIGN KEY (product_key)
        REFERENCES analytics.dim_product(product_key),
    CONSTRAINT fk_fact_date FOREIGN KEY (date_key)
        REFERENCES analytics.dim_date(date_key)
);

-- Helpful indexes for common joins and filters.
CREATE INDEX IF NOT EXISTS ix_stg_orders_customer_id
    ON staging.stg_orders(customer_id);
CREATE INDEX IF NOT EXISTS ix_stg_order_items_order_id
    ON staging.stg_order_items(order_id);
CREATE INDEX IF NOT EXISTS ix_stg_order_items_product_id
    ON staging.stg_order_items(product_id);
CREATE INDEX IF NOT EXISTS ix_fact_sales_order_id
    ON analytics.fact_sales(order_id);
CREATE INDEX IF NOT EXISTS ix_fact_sales_date_key
    ON analytics.fact_sales(date_key);

