-- silver dq
CREATE OR REPLACE VIEW dq.dim_channel AS
SELECT * FROM delta_scan('${SILVER_DQ_PATH}/dim_channel');

CREATE OR REPLACE VIEW dq.dim_city AS
SELECT * FROM delta_scan('${SILVER_DQ_PATH}/dim_city');

CREATE OR REPLACE VIEW dq.dim_date AS
SELECT * FROM delta_scan('${SILVER_DQ_PATH}/dim_date');

CREATE OR REPLACE VIEW dq.dim_gender AS
SELECT * FROM delta_scan('${SILVER_DQ_PATH}/dim_gender');

CREATE OR REPLACE VIEW dq.dim_source AS
SELECT * FROM delta_scan('${SILVER_DQ_PATH}/dim_source');

CREATE OR REPLACE VIEW dq.dim_store AS
SELECT * FROM delta_scan('${SILVER_DQ_PATH}/dim_store');

CREATE OR REPLACE VIEW dq.fact_coupon_redemptions AS
SELECT * FROM delta_scan('${SILVER_DQ_PATH}/fact_coupon_redemptions');

CREATE OR REPLACE VIEW dq.fact_coupons AS
SELECT * FROM delta_scan('${SILVER_DQ_PATH}/fact_coupons');

CREATE OR REPLACE VIEW dq.fact_orders AS
SELECT * FROM delta_scan('${SILVER_DQ_PATH}/fact_orders');

CREATE OR REPLACE VIEW dq.fact_users AS
SELECT * FROM delta_scan('${SILVER_DQ_PATH}/fact_users');

-- gold dq
CREATE OR REPLACE VIEW dq.fact_orders_transaction AS
SELECT * FROM delta_scan('${GOLD_DQ_PATH}/fact_orders_transaction');

CREATE OR REPLACE VIEW dq.fact_rfm AS
SELECT * FROM delta_scan('${GOLD_DQ_PATH}/fact_rfm');

-- -----------------------
-- source registry: silver dq
-- -----------------------
DELETE FROM bi._sources WHERE layer = 'silver_dq';

INSERT INTO bi._sources(layer, name, path) VALUES
('silver_dq','dim_channel','${SILVER_DQ_PATH}/dim_channel'),
('silver_dq','dim_city','${SILVER_DQ_PATH}/dim_city'),
('silver_dq','dim_date','${SILVER_DQ_PATH}/dim_date'),
('silver_dq','dim_gender','${SILVER_DQ_PATH}/dim_gender'),
('silver_dq','dim_source','${SILVER_DQ_PATH}/dim_source'),
('silver_dq','dim_store','${SILVER_DQ_PATH}/dim_store'),
('silver_dq','fact_coupon_redemptions','${SILVER_DQ_PATH}/fact_coupon_redemptions'),
('silver_dq','fact_coupons','${SILVER_DQ_PATH}/fact_coupons'),
('silver_dq','fact_orders','${SILVER_DQ_PATH}/fact_orders'),
('silver_dq','fact_users','${SILVER_DQ_PATH}/fact_users');

-- -----------------------
-- source registry: gold dq
-- -----------------------
DELETE FROM bi._sources WHERE layer = 'gold_dq';

INSERT INTO bi._sources(layer, name, path) VALUES
('gold_dq','fact_orders_transaction','${GOLD_DQ_PATH}/fact_orders_transaction'),
('gold_dq','fact_rfm','${GOLD_DQ_PATH}/fact_rfm');


-- silver quarantine
CREATE OR REPLACE VIEW quarantine.dim_channel AS
SELECT * FROM delta_scan('${SILVER_QUARANTINE_PATH}/dim_channel');

CREATE OR REPLACE VIEW quarantine.dim_city AS
SELECT * FROM delta_scan('${SILVER_QUARANTINE_PATH}/dim_city');

CREATE OR REPLACE VIEW quarantine.dim_date AS
SELECT * FROM delta_scan('${SILVER_QUARANTINE_PATH}/dim_date');

CREATE OR REPLACE VIEW quarantine.dim_gender AS
SELECT * FROM delta_scan('${SILVER_QUARANTINE_PATH}/dim_gender');

CREATE OR REPLACE VIEW quarantine.dim_source AS
SELECT * FROM delta_scan('${SILVER_QUARANTINE_PATH}/dim_source');

CREATE OR REPLACE VIEW quarantine.dim_store AS
SELECT * FROM delta_scan('${SILVER_QUARANTINE_PATH}/dim_store');

CREATE OR REPLACE VIEW quarantine.fact_coupon_redemptions AS
SELECT * FROM delta_scan('${SILVER_QUARANTINE_PATH}/fact_coupon_redemptions');

CREATE OR REPLACE VIEW quarantine.fact_coupons AS
SELECT * FROM delta_scan('${SILVER_QUARANTINE_PATH}/fact_coupons');

CREATE OR REPLACE VIEW quarantine.fact_orders AS
SELECT * FROM delta_scan('${SILVER_QUARANTINE_PATH}/fact_orders');

CREATE OR REPLACE VIEW quarantine.fact_users AS
SELECT * FROM delta_scan('${SILVER_QUARANTINE_PATH}/fact_users');

-- gold quarantine
-- CREATE OR REPLACE VIEW quarantine.fact_orders_transaction AS
-- SELECT * FROM delta_scan('${GOLD_QUARANTINE_PATH}/fact_orders_transaction');

CREATE OR REPLACE VIEW quarantine.fact_rfm AS
SELECT * FROM delta_scan('${GOLD_QUARANTINE_PATH}/fact_rfm');

-- -----------------------
-- source registry: silver quarantine
-- -----------------------
DELETE FROM bi._sources WHERE layer = 'silver_quarantine';

INSERT INTO bi._sources(layer, name, path) VALUES
('silver_quarantine','dim_channel','${SILVER_QUARANTINE_PATH}/dim_channel'),
('silver_quarantine','dim_city','${SILVER_QUARANTINE_PATH}/dim_city'),
('silver_quarantine','dim_date','${SILVER_QUARANTINE_PATH}/dim_date'),
('silver_quarantine','dim_gender','${SILVER_QUARANTINE_PATH}/dim_gender'),
('silver_quarantine','dim_source','${SILVER_QUARANTINE_PATH}/dim_source'),
('silver_quarantine','dim_store','${SILVER_QUARANTINE_PATH}/dim_store'),
('silver_quarantine','fact_coupon_redemptions','${SILVER_QUARANTINE_PATH}/fact_coupon_redemptions'),
('silver_quarantine','fact_coupons','${SILVER_QUARANTINE_PATH}/fact_coupons'),
('silver_quarantine','fact_orders','${SILVER_QUARANTINE_PATH}/fact_orders'),
('silver_quarantine','fact_users','${SILVER_QUARANTINE_PATH}/fact_users');

-- -----------------------
-- source registry: gold quarantine
-- -----------------------
DELETE FROM bi._sources WHERE layer = 'gold_quarantine';

INSERT INTO bi._sources(layer, name, path) VALUES
-- ('gold_quarantine','fact_orders_transaction','${GOLD_QUARANTINE_PATH}/fact_orders_transaction'),
('gold_quarantine','fact_rfm','${GOLD_QUARANTINE_PATH}/fact_rfm');
