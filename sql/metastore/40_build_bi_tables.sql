-- ------------------------------------------------------------
-- Build physical BI tables for all silver/gold views
-- ------------------------------------------------------------
CREATE SCHEMA IF NOT EXISTS bi;

-- -----------------------
-- Silver dims -> BI tables
-- -----------------------
CREATE OR REPLACE TABLE bi.silver__dim_channel AS
SELECT * FROM silver.dim_channel;

CREATE OR REPLACE TABLE bi.silver__dim_city AS
SELECT * FROM silver.dim_city;

CREATE OR REPLACE TABLE bi.silver__dim_date AS
SELECT * FROM silver.dim_date;

CREATE OR REPLACE TABLE bi.silver__dim_gender AS
SELECT * FROM silver.dim_gender;

CREATE OR REPLACE TABLE bi.silver__dim_source AS
SELECT * FROM silver.dim_source;

CREATE OR REPLACE TABLE bi.silver__dim_store AS
SELECT * FROM silver.dim_store;

-- -----------------------
-- Silver facts -> BI tables
-- -----------------------
CREATE OR REPLACE TABLE bi.silver__fact_coupon_redemptions AS
SELECT * FROM silver.fact_coupon_redemptions;

CREATE OR REPLACE TABLE bi.silver__fact_coupons AS
SELECT * FROM silver.fact_coupons;

CREATE OR REPLACE TABLE bi.silver__fact_orders AS
SELECT * FROM silver.fact_orders;

CREATE OR REPLACE TABLE bi.silver__fact_users AS
SELECT * FROM silver.fact_users;

-- -----------------------
-- Gold facts -> BI tables
-- -----------------------
CREATE OR REPLACE TABLE bi.gold__fact_orders_transaction AS
SELECT * FROM gold.fact_orders_transaction;

CREATE OR REPLACE TABLE bi.gold__fact_rfm AS
SELECT * FROM gold.fact_rfm;

-- -----------------------
-- Silver dq -> BI tables
-- -----------------------
CREATE OR REPLACE TABLE bi.dq__silver_dim_channel AS
SELECT * FROM dq.dim_channel;

CREATE OR REPLACE TABLE bi.dq__silver_dim_city AS
SELECT * FROM dq.dim_city;

CREATE OR REPLACE TABLE bi.dq__silver_dim_date AS
SELECT * FROM dq.dim_date;

CREATE OR REPLACE TABLE bi.dq__silver_dim_gender AS
SELECT * FROM dq.dim_gender;

CREATE OR REPLACE TABLE bi.dq__silver_dim_source AS
SELECT * FROM dq.dim_source;

CREATE OR REPLACE TABLE bi.dq__silver_dim_store AS
SELECT * FROM dq.dim_store;

CREATE OR REPLACE TABLE bi.dq__silver_fact_coupon_redemptions AS
SELECT * FROM dq.fact_coupon_redemptions;

CREATE OR REPLACE TABLE bi.dq__silver_fact_coupons AS
SELECT * FROM dq.fact_coupons;

CREATE OR REPLACE TABLE bi.dq__silver_fact_orders AS
SELECT * FROM dq.fact_orders;

CREATE OR REPLACE TABLE bi.dq__silver_fact_users AS
SELECT * FROM dq.fact_users;

-- -----------------------
-- Gold dq -> BI tables
-- -----------------------
CREATE OR REPLACE TABLE bi.dq__gold_fact_orders_transaction AS
SELECT * FROM dq.fact_orders_transaction;

CREATE OR REPLACE TABLE bi.dq__gold_fact_rfm AS
SELECT * FROM dq.fact_rfm;

-- -----------------------
-- Silver quarantine -> BI tables
-- -----------------------
CREATE OR REPLACE TABLE bi.quarantine__silver_dim_channel AS
SELECT * FROM quarantine.dim_channel;

CREATE OR REPLACE TABLE bi.quarantine__silver_dim_city AS
SELECT * FROM quarantine.dim_city;

CREATE OR REPLACE TABLE bi.quarantine__silver_dim_date AS
SELECT * FROM quarantine.dim_date;

CREATE OR REPLACE TABLE bi.quarantine__silver_dim_gender AS
SELECT * FROM quarantine.dim_gender;

CREATE OR REPLACE TABLE bi.quarantine__silver_dim_source AS
SELECT * FROM quarantine.dim_source;

CREATE OR REPLACE TABLE bi.quarantine__silver_dim_store AS
SELECT * FROM quarantine.dim_store;

CREATE OR REPLACE TABLE bi.quarantine__silver_fact_coupon_redemptions AS
SELECT * FROM quarantine.fact_coupon_redemptions;

CREATE OR REPLACE TABLE bi.quarantine__silver_fact_coupons AS
SELECT * FROM quarantine.fact_coupons;

CREATE OR REPLACE TABLE bi.quarantine__silver_fact_orders AS
SELECT * FROM quarantine.fact_orders;

CREATE OR REPLACE TABLE bi.quarantine__silver_fact_users AS
SELECT * FROM quarantine.fact_users;

-- -----------------------
-- Gold quarantine -> BI tables
-- -----------------------
-- CREATE OR REPLACE TABLE bi.quarantine__gold_fact_orders_transaction AS
-- SELECT * FROM quarantine.fact_orders_transaction;

CREATE OR REPLACE TABLE bi.quarantine__gold_fact_rfm AS
SELECT * FROM quarantine.fact_rfm;

-- -----------------------
-- Silver + Gold dq -> BI tables
-- -----------------------
CREATE OR REPLACE TABLE bi.dq_metrics_all AS
SELECT * FROM dq.dim_channel
UNION ALL
SELECT * FROM dq.dim_city
UNION ALL
SELECT * FROM dq.dim_date
UNION ALL
SELECT * FROM dq.dim_gender
UNION ALL
SELECT * FROM dq.dim_source
UNION ALL
SELECT * FROM dq.dim_store
UNION ALL
SELECT * FROM dq.fact_coupon_redemptions
UNION ALL
SELECT * FROM dq.fact_coupons
UNION ALL
SELECT * FROM dq.fact_orders
UNION ALL
SELECT * FROM dq.fact_users
UNION ALL
SELECT * FROM dq.fact_orders_transaction
UNION ALL
SELECT * FROM dq.fact_rfm;