-- ============================================================================
-- DEV platform objects. Idempotent: safe to re-run.
-- Run:  snow sql -c de_dev -f snowflake/setup/01_dev_platform.sql
-- Prod: same file with DEV -> PROD (done in the CI/CD folder later).
--
--   ACCOUNTADMIN  creates role, warehouse, resource monitor, database
--   DE_DEV_ROLE   owns DE_DEV and everything inside it (loader + dbt run as this)
-- ============================================================================

USE ROLE ACCOUNTADMIN;

-- ---- role: least privilege for the pipeline --------------------------------
CREATE ROLE IF NOT EXISTS DE_DEV_ROLE COMMENT = 'DE pipeline (dev): loader + dbt';
GRANT ROLE DE_DEV_ROLE TO ROLE SYSADMIN;          -- keep the standard role hierarchy
SET me = '"' || CURRENT_USER() || '"';
GRANT ROLE DE_DEV_ROLE TO USER IDENTIFIER($me);

-- ---- compute: smallest size, stops after 60s idle ---------------------------
-- WAREHOUSE_TYPE is explicit: this account defaults new warehouses to ADAPTIVE,
-- which ignores WAREHOUSE_SIZE / AUTO_SUSPEND. STANDARD keeps dev cost predictable.
CREATE WAREHOUSE IF NOT EXISTS WH_DE_DEV
  WAREHOUSE_TYPE = 'STANDARD'
  WAREHOUSE_SIZE = XSMALL
  AUTO_SUSPEND = 60
  AUTO_RESUME = TRUE
  INITIALLY_SUSPENDED = TRUE
  COMMENT = 'DE pipeline (dev)';
-- re-assert settings on every run (fixes drift if someone changed them)
ALTER WAREHOUSE WH_DE_DEV SET WAREHOUSE_SIZE = XSMALL AUTO_SUSPEND = 60 AUTO_RESUME = TRUE;

-- ---- cost guard: 10 credits / month on the dev warehouse ---------------------
CREATE RESOURCE MONITOR IF NOT EXISTS RM_DE_DEV
  WITH CREDIT_QUOTA = 10
  FREQUENCY = MONTHLY
  START_TIMESTAMP = IMMEDIATELY
  TRIGGERS ON 75 PERCENT DO NOTIFY
           ON 100 PERCENT DO SUSPEND
           ON 110 PERCENT DO SUSPEND_IMMEDIATE;
ALTER WAREHOUSE WH_DE_DEV SET RESOURCE_MONITOR = RM_DE_DEV;
GRANT USAGE, OPERATE ON WAREHOUSE WH_DE_DEV TO ROLE DE_DEV_ROLE;

-- ---- database: owned by the pipeline role ------------------------------------
CREATE DATABASE IF NOT EXISTS DE_DEV COMMENT = 'DE pipeline (dev)';
GRANT OWNERSHIP ON DATABASE DE_DEV TO ROLE DE_DEV_ROLE COPY CURRENT GRANTS;

-- ---- everything inside the database is created by the pipeline role ----------
USE ROLE DE_DEV_ROLE;
USE WAREHOUSE WH_DE_DEV;
USE DATABASE DE_DEV;

CREATE SCHEMA IF NOT EXISTS RAW       COMMENT = 'bronze: API pages as VARIANT, loaded by Python';
CREATE SCHEMA IF NOT EXISTS STAGING   COMMENT = 'silver: dbt staging models (typed, cleaned, PII-safe)';
CREATE SCHEMA IF NOT EXISTS SNAPSHOTS COMMENT = 'SCD2: dbt snapshots';
CREATE SCHEMA IF NOT EXISTS MARTS     COMMENT = 'gold: dbt marts';

CREATE FILE FORMAT IF NOT EXISTS RAW.JSON_FF
  TYPE = JSON
  STRIP_OUTER_ARRAY = FALSE
  COMMENT = 'one raw page file = one JSON object {_meta, data}';

CREATE STAGE IF NOT EXISTS RAW.LAKE_STAGE
  FILE_FORMAT = RAW.JSON_FF
  ENCRYPTION = (TYPE = 'SNOWFLAKE_SSE')
  DIRECTORY = (ENABLE = TRUE)
  COMMENT = 'raw page files uploaded from the local lake: <source>/<run_date>/<batch_id>/page_NNNNN.json';

-- one table for ALL sources: one row per API page (template-friendly)
CREATE TABLE IF NOT EXISTS RAW.API_PAGES (
  SOURCE        STRING        NOT NULL,
  BATCH_ID      STRING        NOT NULL,
  RUN_DATE      DATE          NOT NULL,
  PAGE          NUMBER        NOT NULL,
  FETCHED_AT    TIMESTAMP_TZ,
  FILE_NAME     STRING        NOT NULL,
  FILE_MD5      STRING,
  PAYLOAD       VARIANT       NOT NULL,       -- the API response exactly as received
  LOADED_AT     TIMESTAMP_TZ  DEFAULT CURRENT_TIMESTAMP()
) COMMENT = 'bronze: one row per raw page file; only batches with a COMPLETE manifest are loaded';

-- which batches are in Snowflake (manifest-level idempotency)
CREATE TABLE IF NOT EXISTS RAW.LOAD_LOG (
  SOURCE           STRING,
  BATCH_ID         STRING,
  RUN_DATE         DATE,
  FILES            NUMBER,
  RECORDS_EXPECTED NUMBER,
  RECORDS_LOADED   NUMBER,
  STATUS           STRING,
  MESSAGE          STRING,
  LOADED_AT        TIMESTAMP_TZ DEFAULT CURRENT_TIMESTAMP()
);

SHOW SCHEMAS IN DATABASE DE_DEV;
