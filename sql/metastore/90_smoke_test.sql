-- 1) schema
SELECT schema_name
FROM information_schema.schemata
WHERE schema_name IN ('silver','gold','bi')
ORDER BY schema_name;

-- 2) 列表（DuckDB）
SHOW TABLES FROM silver;
SHOW TABLES FROM gold;
SHOW TABLES FROM bi;

-- 3) row count
SELECT 'silver.dim_store' AS table_name, COUNT(*) AS cnt FROM silver.dim_store;
SELECT 'silver.fact_orders' AS table_name, COUNT(*) AS cnt FROM silver.fact_orders;

SELECT 'gold.fact_orders_transaction' AS table_name, COUNT(*) AS cnt FROM gold.fact_orders_transaction;
SELECT 'gold.fact_rfm' AS table_name, COUNT(*) AS cnt FROM gold.fact_rfm;

SELECT 'bi.silver__dim_store' AS table_name, COUNT(*) AS cnt FROM bi.silver__dim_store;
SELECT 'bi.silver__fact_orders' AS table_name, COUNT(*) AS cnt FROM bi.silver__fact_orders;
SELECT 'bi.gold__fact_orders_transaction' AS table_name, COUNT(*) AS cnt FROM bi.gold__fact_orders_transaction;
SELECT 'bi.gold__fact_rfm' AS table_name, COUNT(*) AS cnt FROM bi.gold__fact_rfm;

-- 4) 查來源路徑（用 registry 取代 Spark 的 DESCRIBE FORMATTED）
SELECT * FROM bi._sources ORDER BY layer, name;
