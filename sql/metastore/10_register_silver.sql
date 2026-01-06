-- dims
CREATE OR REPLACE VIEW silver.dim_channel AS
SELECT * FROM delta_scan('${SILVER_PATH}/dim_channel');

CREATE OR REPLACE VIEW silver.dim_city AS
SELECT * FROM delta_scan('${SILVER_PATH}/dim_city');

CREATE OR REPLACE VIEW silver.dim_date AS
SELECT * FROM delta_scan('${SILVER_PATH}/dim_date');

CREATE OR REPLACE VIEW silver.dim_gender AS
SELECT * FROM delta_scan('${SILVER_PATH}/dim_gender');

CREATE OR REPLACE VIEW silver.dim_source AS
SELECT * FROM delta_scan('${SILVER_PATH}/dim_source');

CREATE OR REPLACE VIEW silver.dim_store AS
SELECT * FROM delta_scan('${SILVER_PATH}/dim_store');

-- facts
CREATE OR REPLACE VIEW silver.fact_coupon_redemptions AS
SELECT * FROM delta_scan('${SILVER_PATH}/fact_coupon_redemptions');

CREATE OR REPLACE VIEW silver.fact_coupons AS
SELECT * FROM delta_scan('${SILVER_PATH}/fact_coupons');

CREATE OR REPLACE VIEW silver.fact_orders AS
SELECT * FROM delta_scan('${SILVER_PATH}/fact_orders');

CREATE OR REPLACE VIEW silver.fact_users AS
SELECT * FROM delta_scan('${SILVER_PATH}/fact_users');

-- source registry
DELETE FROM bi._sources WHERE layer='silver';

INSERT INTO bi._sources(layer, name, path) VALUES
('silver','dim_channel','${SILVER_PATH}/dim_channel'),
('silver','dim_city','${SILVER_PATH}/dim_city'),
('silver','dim_date','${SILVER_PATH}/dim_date'),
('silver','dim_gender','${SILVER_PATH}/dim_gender'),
('silver','dim_source','${SILVER_PATH}/dim_source'),
('silver','dim_store','${SILVER_PATH}/dim_store'),
('silver','fact_coupon_redemptions','${SILVER_PATH}/fact_coupon_redemptions'),
('silver','fact_coupons','${SILVER_PATH}/fact_coupons'),
('silver','fact_orders','${SILVER_PATH}/fact_orders'),
('silver','fact_users','${SILVER_PATH}/fact_users');
