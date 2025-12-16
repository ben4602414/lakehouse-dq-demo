USE ${GOLD_DB};

CREATE TABLE IF NOT EXISTS fact_orders_transaction USING DELTA LOCATION '${GOLD_PATH}/fact_orders_transaction';
CREATE TABLE IF NOT EXISTS fact_rfm               USING DELTA LOCATION '${GOLD_PATH}/fact_rfm';
