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
