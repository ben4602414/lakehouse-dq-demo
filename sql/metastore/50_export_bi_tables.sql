-- ============================================================
-- Export BI tables to Parquet (one table = one folder)
-- Folder pattern: ${EXPORT_PATH}/{table_name}/data.parquet
-- ============================================================

-- -----------------------
-- Silver dims
-- -----------------------
COPY bi.silver__dim_channel
TO '${EXPORT_PATH}/silver__dim_channel.parquet'
(FORMAT PARQUET, OVERWRITE_OR_IGNORE);

COPY bi.silver__dim_city
TO '${EXPORT_PATH}/silver__dim_city.parquet'
(FORMAT PARQUET, OVERWRITE_OR_IGNORE);

COPY bi.silver__dim_date
TO '${EXPORT_PATH}/silver__dim_date.parquet'
(FORMAT PARQUET, OVERWRITE_OR_IGNORE);

COPY bi.silver__dim_gender
TO '${EXPORT_PATH}/silver__dim_gender.parquet'
(FORMAT PARQUET, OVERWRITE_OR_IGNORE);

COPY bi.silver__dim_source
TO '${EXPORT_PATH}/silver__dim_source.parquet'
(FORMAT PARQUET, OVERWRITE_OR_IGNORE);

COPY bi.silver__dim_store
TO '${EXPORT_PATH}/silver__dim_store.parquet'
(FORMAT PARQUET, OVERWRITE_OR_IGNORE);

-- -----------------------
-- Silver facts
-- -----------------------
COPY bi.silver__fact_coupon_redemptions
TO '${EXPORT_PATH}/silver__fact_coupon_redemptions.parquet'
(FORMAT PARQUET, OVERWRITE_OR_IGNORE);

COPY bi.silver__fact_coupons
TO '${EXPORT_PATH}/silver__fact_coupons.parquet'
(FORMAT PARQUET, OVERWRITE_OR_IGNORE);

COPY bi.silver__fact_orders
TO '${EXPORT_PATH}/silver__fact_orders.parquet'
(FORMAT PARQUET, OVERWRITE_OR_IGNORE);

COPY bi.silver__fact_users
TO '${EXPORT_PATH}/silver__fact_users.parquet'
(FORMAT PARQUET, OVERWRITE_OR_IGNORE);

-- -----------------------
-- Gold facts
-- -----------------------
COPY bi.gold__fact_orders_transaction
TO '${EXPORT_PATH}/gold__fact_orders_transaction.parquet'
(FORMAT PARQUET, OVERWRITE_OR_IGNORE);

COPY bi.gold__fact_rfm
TO '${EXPORT_PATH}/gold__fact_rfm.parquet'
(FORMAT PARQUET, OVERWRITE_OR_IGNORE);

-- -----------------------
-- DQ
-- -----------------------
COPY bi.dq_metrics_all
TO '${EXPORT_DQ_PATH}/dq_metrics_all.parquet'
(FORMAT PARQUET, OVERWRITE_OR_IGNORE);

-- -----------------------
-- Silver quarantine
-- -----------------------
COPY bi.quarantine__silver_dim_channel
TO '${EXPORT_QUARANTINE_PATH}/silver__dim_channel.parquet'
(FORMAT PARQUET, OVERWRITE_OR_IGNORE);

COPY bi.quarantine__silver_dim_city
TO '${EXPORT_QUARANTINE_PATH}/silver__dim_city.parquet'
(FORMAT PARQUET, OVERWRITE_OR_IGNORE);

COPY bi.quarantine__silver_dim_date
TO '${EXPORT_QUARANTINE_PATH}/silver__dim_date.parquet'
(FORMAT PARQUET, OVERWRITE_OR_IGNORE);

COPY bi.quarantine__silver_dim_gender
TO '${EXPORT_QUARANTINE_PATH}/silver__dim_gender.parquet'
(FORMAT PARQUET, OVERWRITE_OR_IGNORE);

COPY bi.quarantine__silver_dim_source
TO '${EXPORT_QUARANTINE_PATH}/silver__dim_source.parquet'
(FORMAT PARQUET, OVERWRITE_OR_IGNORE);

COPY bi.quarantine__silver_dim_store
TO '${EXPORT_QUARANTINE_PATH}/silver__dim_store.parquet'
(FORMAT PARQUET, OVERWRITE_OR_IGNORE);

COPY bi.quarantine__silver_fact_coupon_redemptions
TO '${EXPORT_QUARANTINE_PATH}/silver__fact_coupon_redemptions.parquet'
(FORMAT PARQUET, OVERWRITE_OR_IGNORE);

COPY bi.quarantine__silver_fact_coupons
TO '${EXPORT_QUARANTINE_PATH}/silver__fact_coupons.parquet'
(FORMAT PARQUET, OVERWRITE_OR_IGNORE);

COPY bi.quarantine__silver_fact_orders
TO '${EXPORT_QUARANTINE_PATH}/silver__fact_orders.parquet'
(FORMAT PARQUET, OVERWRITE_OR_IGNORE);

COPY bi.quarantine__silver_fact_users
TO '${EXPORT_QUARANTINE_PATH}/silver__fact_users.parquet'
(FORMAT PARQUET, OVERWRITE_OR_IGNORE);
-- -----------------------
-- Gold quarantine
-- -----------------------
-- COPY bi.quarantine__gold_fact_orders_transaction
-- TO '${EXPORT_QUARANTINE_PATH}/quarantine__gold_fact_orders_transaction.parquet'
-- (FORMAT PARQUET, OVERWRITE_OR_IGNORE);

COPY bi.quarantine__gold_fact_rfm
TO '${EXPORT_QUARANTINE_PATH}/gold__fact_rfm.parquet'
(FORMAT PARQUET, OVERWRITE_OR_IGNORE);