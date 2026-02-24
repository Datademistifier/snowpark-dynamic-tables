-- =============================================================
-- FILE: sql/01_setup.sql
-- PURPOSE: Schema and objects needed for Snowpark ML project
-- RUN AS: SYSADMIN
-- =============================================================

USE ROLE      SYSADMIN;
USE DATABASE  RETAIL_PIPELINE;
USE WAREHOUSE PROCESS_WH;

-- Schema for all Snowpark ML objects
CREATE SCHEMA IF NOT EXISTS RETAIL_PIPELINE.SNOWPARK_ML
    COMMENT = 'Snowpark Python ML pipeline — features, models, scores';

USE SCHEMA SNOWPARK_ML;

-- Stage for UDF code files
CREATE STAGE IF NOT EXISTS UDF_STAGE
    COMMENT = 'Stage for Snowpark UDF and stored procedure code';

-- Grant Cortex user role for ML functions
GRANT DATABASE ROLE SNOWFLAKE.CORTEX_USER TO ROLE SYSADMIN;

SELECT 'Setup complete — SNOWPARK_ML schema ready' AS status;
