-- Databricks notebook source
-- Creates the Unity Catalog objects for the orders demo.
-- Run once (safe to re-run: IF NOT EXISTS).

CREATE CATALOG IF NOT EXISTS practice_dev
COMMENT 'Practice: online store data (development environment)';

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS practice_dev.bronze COMMENT 'Raw data, exactly as received';
CREATE SCHEMA IF NOT EXISTS practice_dev.silver COMMENT 'Cleaned and de-duplicated data';
CREATE SCHEMA IF NOT EXISTS practice_dev.gold   COMMENT 'Final business reports';

-- COMMAND ----------

CREATE VOLUME IF NOT EXISTS practice_dev.bronze.raw_files
COMMENT 'Landing area for incoming CSV files';

-- COMMAND ----------

-- Example permissions (replace with real group names before running):
-- GRANT USE CATALOG ON CATALOG practice_dev TO `analysts`;
-- GRANT USE SCHEMA  ON SCHEMA  practice_dev.gold TO `analysts`;
-- GRANT SELECT      ON SCHEMA  practice_dev.gold TO `analysts`;
-- GRANT ALL PRIVILEGES ON CATALOG practice_dev TO `data_engineers`;
