-- =============================================================
-- FILE: sql/02_dynamic_tables.sql
-- PURPOSE: Dynamic Tables that auto-refresh from scoring output
-- RUN AFTER: Snowpark scripts have populated CUSTOMER_CHURN_SCORES
-- =============================================================

USE ROLE      SYSADMIN;
USE DATABASE  RETAIL_PIPELINE;
USE SCHEMA    SNOWPARK_ML;
USE WAREHOUSE PROCESS_WH;


-- =============================================================
-- DYNAMIC TABLE 1: Churn Risk Summary by Segment
-- Auto-refreshes whenever CUSTOMER_CHURN_SCORES is updated
-- =============================================================
CREATE OR REPLACE DYNAMIC TABLE DT_CHURN_RISK_SUMMARY
    TARGET_LAG = '1 minute'
    WAREHOUSE  = PROCESS_WH
    COMMENT    = 'Auto-refreshing churn risk summary by segment and value tier'
AS
SELECT
    CHURN_RISK_LABEL,
    VALUE_SEGMENT,
    COUNT(*)                        AS customer_count,
    AVG(CHURN_RISK_SCORE)           AS avg_risk_score,
    SUM(LIFETIME_VALUE)             AS total_at_risk_revenue,
    AVG(LIFETIME_VALUE)             AS avg_lifetime_value,
    AVG(TOTAL_ORDERS)               AS avg_orders,
    AVG(DAYS_SINCE_LAST_ORDER)      AS avg_days_since_order
FROM CUSTOMER_CHURN_SCORES
GROUP BY CHURN_RISK_LABEL, VALUE_SEGMENT
ORDER BY CHURN_RISK_LABEL, VALUE_SEGMENT;


-- =============================================================
-- DYNAMIC TABLE 2: High Risk Customers (action list)
-- Auto-refreshes — always shows current high-risk customers
-- =============================================================
CREATE OR REPLACE DYNAMIC TABLE DT_HIGH_RISK_CUSTOMERS
    TARGET_LAG = '1 minute'
    WAREHOUSE  = PROCESS_WH
    COMMENT    = 'Auto-refreshing list of high-risk churn customers for outreach'
AS
SELECT
    s.CUSTOMER_ID,
    s.CHURN_RISK_SCORE,
    s.CHURN_RISK_LABEL,
    s.VALUE_SEGMENT,
    s.LIFETIME_VALUE,
    s.TOTAL_ORDERS,
    s.DAYS_SINCE_LAST_ORDER,
    s.SCORED_AT,
    -- Priority rank: high value + high risk first
    RANK() OVER (
        ORDER BY
            s.LIFETIME_VALUE        DESC,
            s.CHURN_RISK_SCORE      DESC,
            s.DAYS_SINCE_LAST_ORDER DESC
    ) AS outreach_priority_rank
FROM CUSTOMER_CHURN_SCORES AS s
WHERE s.CHURN_RISK_LABEL = 'High Risk'
ORDER BY outreach_priority_rank;


-- =============================================================
-- DYNAMIC TABLE 3: Pipeline Run Log summary
-- =============================================================
CREATE OR REPLACE DYNAMIC TABLE DT_SCORING_SUMMARY
    TARGET_LAG = '5 minutes'
    WAREHOUSE  = PROCESS_WH
    COMMENT    = 'Summary stats from latest scoring run'
AS
SELECT
    DATE(SCORED_AT)                 AS scoring_date,
    MAX(SCORED_AT)                  AS last_scored_at,
    COUNT(*)                        AS total_customers_scored,
    SUM(CASE WHEN CHURN_RISK_LABEL = 'High Risk'   THEN 1 ELSE 0 END) AS high_risk_count,
    SUM(CASE WHEN CHURN_RISK_LABEL = 'Medium Risk' THEN 1 ELSE 0 END) AS medium_risk_count,
    SUM(CASE WHEN CHURN_RISK_LABEL = 'Low Risk'    THEN 1 ELSE 0 END) AS low_risk_count,
    ROUND(AVG(CHURN_RISK_SCORE), 2) AS avg_churn_score,
    SUM(LIFETIME_VALUE)             AS total_customer_value
FROM CUSTOMER_CHURN_SCORES
GROUP BY DATE(SCORED_AT);


-- Verify dynamic tables
SHOW DYNAMIC TABLES IN SCHEMA RETAIL_PIPELINE.SNOWPARK_ML;

SELECT * FROM DT_CHURN_RISK_SUMMARY   ORDER BY CHURN_RISK_LABEL;
SELECT * FROM DT_HIGH_RISK_CUSTOMERS  ORDER BY outreach_priority_rank LIMIT 10;
SELECT * FROM DT_SCORING_SUMMARY;
