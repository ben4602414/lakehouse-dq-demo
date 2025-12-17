CREATE OR REPLACE VIEW gold.fact_orders_transaction AS
SELECT * FROM delta_scan('${GOLD_PATH}/fact_orders_transaction');

CREATE OR REPLACE VIEW gold.fact_rfm AS
SELECT * FROM delta_scan('${GOLD_PATH}/fact_rfm');

DELETE FROM bi._sources WHERE layer='gold';

INSERT INTO bi._sources(layer, name, path) VALUES
('gold','fact_orders_transaction','${GOLD_PATH}/fact_orders_transaction'),
('gold','fact_rfm','${GOLD_PATH}/fact_rfm');
