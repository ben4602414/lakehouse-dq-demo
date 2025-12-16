-- 90_smoke_test.sql

-- 1) 確認 DB 是否存在
SHOW DATABASES;

-- 2) Silver: 至少確認一張 dim / 一張 fact 讀得到
USE ${SILVER_DB};

SHOW TABLES;

SELECT 'silver.dim_store' AS table_name, COUNT(*) AS cnt FROM dim_store;
SELECT 'silver.fact_orders' AS table_name, COUNT(*) AS cnt FROM fact_orders;

-- 3) Gold: 確認兩張 gold 表都讀得到
USE ${GOLD_DB};

SHOW TABLES;

SELECT 'gold.fact_orders_transaction' AS table_name, COUNT(*) AS cnt FROM fact_orders_transaction;
SELECT 'gold.fact_rfm' AS table_name, COUNT(*) AS cnt FROM fact_rfm;

-- 4) 確認 Provider/Location 沒跑掉（Delta & 路徑）
DESCRIBE FORMATTED ${SILVER_DB}.dim_store;
DESCRIBE FORMATTED ${GOLD_DB}.fact_orders_transaction;
DESCRIBE FORMATTED ${GOLD_DB}.fact_rfm;
