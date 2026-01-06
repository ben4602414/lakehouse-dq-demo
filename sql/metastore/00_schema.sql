-- schemas
CREATE SCHEMA IF NOT EXISTS lakehouse_bi.silver;
CREATE SCHEMA IF NOT EXISTS lakehouse_bi.gold;
CREATE SCHEMA IF NOT EXISTS lakehouse_bi.bi;
CREATE SCHEMA IF NOT EXISTS lakehouse_bi.dq;
CREATE SCHEMA IF NOT EXISTS lakehouse_bi.quarantine;

DROP TABLE IF EXISTS lakehouse_bi.bi._sources;

-- metadata table
CREATE TABLE IF NOT EXISTS lakehouse_bi.bi._sources (
  layer       VARCHAR,
  name        VARCHAR,
  path        VARCHAR,
  created_at  TIMESTAMP DEFAULT now(),
  PRIMARY KEY (layer, name)
);
