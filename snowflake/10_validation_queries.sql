-- =====================================================
-- 10. End-to-End Pipeline Validation
-- Project: NZ EV Analytics
-- =====================================================

USE ROLE ACCOUNTADMIN;
USE WAREHOUSE EV_WH_DEV;
USE DATABASE NZ_EV_ANALYTICS_DEV;


-- =====================================================
-- 1. Environment Verification
-- =====================================================

SHOW SCHEMAS IN DATABASE NZ_EV_ANALYTICS_DEV;

SHOW TABLES IN DATABASE NZ_EV_ANALYTICS_DEV;

SHOW VIEWS IN DATABASE NZ_EV_ANALYTICS_DEV;


-- =====================================================
-- 2. Source File Availability
-- =====================================================

LIST @LANDING.EV_SOURCES;


-- =====================================================
-- 3. Configuration Verification
-- =====================================================

SELECT * FROM CONFIG.INGESTION_CONFIG
ORDER BY SOURCE_NAME;

SELECT * FROM CONFIG.FILE_MANIFEST
ORDER BY SOURCE_NAME, SNAPSHOT_DATE;

SELECT * FROM CONFIG.DQ_RULE_CONFIG
ORDER BY SOURCE_NAME, RULE_CODE;


-- =====================================================
-- 4. Landing Record Counts
-- =====================================================

SELECT 'RAW_VEHICLES' AS TABLE_NAME, COUNT(*) AS ROW_COUNT
FROM LANDING.RAW_VEHICLES

UNION ALL

SELECT 'RAW_CHARGING_STATIONS', COUNT(*)
FROM LANDING.RAW_CHARGING_STATIONS

UNION ALL

SELECT 'RAW_TERRITORIAL_AUTHORITY', COUNT(*)
FROM LANDING.RAW_TERRITORIAL_AUTHORITY;


-- =====================================================
-- 5. Ingestion Audit
-- =====================================================

SELECT
    ATTEMPT_ID,
    SOURCE_NAME,
    FILE_NAME,
    DELIVERY_DATE,
    STARTED_AT,
    FINISHED_AT,
    LOAD_STATUS,
    ROWS_LOADED,
    ARCHIVE_STATUS,
    ODS_PROCESSED_AT,
    ERROR_MESSAGE
FROM AUDIT.INGESTION_AUDIT
ORDER BY STARTED_AT DESC;


-- =====================================================
-- 6. File-Level Data Quality and Reconciliation
-- =====================================================

SELECT
    SOURCE_NAME,
    FILE_NAME,
    CHECKED_AT,
    EXPECTED_ROWS,
    OBSERVED_ROWS,
    DISTINCT_IDS,
    VALID_ROWS,
    REJECTED_ROWS,
    REJECTION_PCT,
    THRESHOLD_PCT,
    EXPECTED_PLUGINS,
    OBSERVED_PLUGINS,
    WARNING_COUNT,
    BATCH_STATUS
FROM AUDIT.FILE_QUALITY_AUDIT
ORDER BY CHECKED_AT DESC;


-- =====================================================
-- 7. Rejected Records
-- =====================================================

SELECT *
FROM AUDIT.REJECTED_RECORDS
ORDER BY REJECTED_AT DESC, FILE_ROW_NUMBER;


-- Rejection summary by source and error

SELECT
    SOURCE_NAME,
    ERROR_CATEGORY,
    ERROR_CODE,
    RESOLUTION_STATUS,
    COUNT(*) AS REJECTED_COUNT
FROM AUDIT.REJECTED_RECORDS
GROUP BY
    SOURCE_NAME,
    ERROR_CATEGORY,
    ERROR_CODE,
    RESOLUTION_STATUS
ORDER BY SOURCE_NAME, REJECTED_COUNT DESC;


-- Daily rejection monitoring

SELECT
    TO_DATE(REJECTED_AT) AS REJECTION_DATE,
    SOURCE_NAME,
    COUNT(*) AS REJECTED_COUNT
FROM AUDIT.REJECTED_RECORDS
GROUP BY 1, 2
ORDER BY 1 DESC, 2;


-- =====================================================
-- 8. Staging Record Counts
-- =====================================================

SELECT 'STG_VEHICLES' AS TABLE_NAME, COUNT(*) AS ROW_COUNT
FROM STAGING.STG_VEHICLES

UNION ALL

SELECT 'STG_CHARGING_STATIONS', COUNT(*)
FROM STAGING.STG_CHARGING_STATIONS

UNION ALL

SELECT 'STG_TERRITORIAL_AUTHORITY', COUNT(*)
FROM STAGING.STG_TERRITORIAL_AUTHORITY;


-- =====================================================
-- 9. ODS Record Counts
-- =====================================================

SELECT 'ODS_VEHICLES' AS TABLE_NAME, COUNT(*) AS ROW_COUNT
FROM ODS.ODS_VEHICLES

UNION ALL

SELECT 'ODS_CHARGING_STATIONS', COUNT(*)
FROM ODS.ODS_CHARGING_STATIONS

UNION ALL

SELECT 'ODS_TERRITORIAL_AUTHORITY', COUNT(*)
FROM ODS.ODS_TERRITORIAL_AUTHORITY;


-- =====================================================
-- 10. SCD Type 2 Historical Tracking
-- =====================================================

SELECT
    'ODS_VEHICLES' AS TABLE_NAME,
    COUNT(*) AS TOTAL_RECORDS,
    COUNT_IF(DBT_VALID_TO IS NULL) AS CURRENT_RECORDS,
    COUNT_IF(DBT_VALID_TO IS NOT NULL) AS HISTORICAL_RECORDS
FROM ODS.ODS_VEHICLES

UNION ALL

SELECT
    'ODS_CHARGING_STATIONS',
    COUNT(*),
    COUNT_IF(DBT_VALID_TO IS NULL),
    COUNT_IF(DBT_VALID_TO IS NOT NULL)
FROM ODS.ODS_CHARGING_STATIONS

UNION ALL

SELECT
    'ODS_TERRITORIAL_AUTHORITY',
    COUNT(*),
    COUNT_IF(DBT_VALID_TO IS NULL),
    COUNT_IF(DBT_VALID_TO IS NOT NULL)
FROM ODS.ODS_TERRITORIAL_AUTHORITY;


-- Vehicle snapshot history

SELECT *
FROM ODS.ODS_VEHICLES
WHERE DBT_VALID_TO IS NOT NULL
ORDER BY DBT_VALID_FROM DESC;


-- =====================================================
-- 11. Dimension Record Counts
-- =====================================================

SELECT 'DIM_VEHICLE' AS TABLE_NAME, COUNT(*) AS ROW_COUNT
FROM MARTS.DIM_VEHICLE

UNION ALL

SELECT 'DIM_CHARGING_STATION', COUNT(*)
FROM MARTS.DIM_CHARGING_STATION

UNION ALL

SELECT 'DIM_TERRITORIAL_AUTHORITY', COUNT(*)
FROM MARTS.DIM_TERRITORIAL_AUTHORITY

UNION ALL

SELECT 'DIM_DATE', COUNT(*)
FROM MARTS.DIM_DATE;


-- =====================================================
-- 12. Fact Record Counts
-- =====================================================

SELECT 'FACT_VEHICLE_REGISTRATION' AS TABLE_NAME,
       COUNT(*) AS ROW_COUNT
FROM MARTS.FACT_VEHICLE_REGISTRATION

UNION ALL

SELECT 'FACT_CHARGING_INFRASTRUCTURE', COUNT(*)
FROM MARTS.FACT_CHARGING_INFRASTRUCTURE

UNION ALL

SELECT 'FACT_REGIONAL_EV_SUMMARY', COUNT(*)
FROM MARTS.FACT_REGIONAL_EV_SUMMARY

UNION ALL

SELECT 'FACT_ANNUAL_EV_SUMMARY', COUNT(*)
FROM MARTS.FACT_ANNUAL_EV_SUMMARY

UNION ALL

SELECT 'FACT_NATIONAL_EV_SUMMARY', COUNT(*)
FROM MARTS.FACT_NATIONAL_EV_SUMMARY;


-- =====================================================
-- 13. Dashboard Data Verification
-- =====================================================

-- National KPIs

SELECT *
FROM MARTS.FACT_NATIONAL_EV_SUMMARY;


-- Regional infrastructure analysis

SELECT *
FROM MARTS.FACT_REGIONAL_EV_SUMMARY;


-- Historical EV adoption and infrastructure growth

SELECT *
FROM MARTS.FACT_ANNUAL_EV_SUMMARY;


-- =====================================================
-- 14. Security Verification
-- =====================================================

SHOW GRANTS TO ROLE EV_DBT_DEV;

SHOW GRANTS TO ROLE EV_TABLEAU_READONLY;

SHOW FUTURE GRANTS TO ROLE EV_DBT_DEV;

SHOW FUTURE GRANTS TO ROLE EV_TABLEAU_READONLY;


-- =====================================================
-- End of Validation Script
-- =====================================================
