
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

SELECT *
FROM CONFIG.INGESTION_CONFIG
ORDER BY SOURCE_NAME;

SELECT *
FROM CONFIG.FILE_MANIFEST
ORDER BY SOURCE_NAME, SNAPSHOT_DATE;

-- Configured rule definitions.
-- Individual business rules are currently implemented
-- directly in the quality validation macro.

SELECT *
FROM CONFIG.DQ_RULE_CONFIG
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
    FILE_KEY,
    DELIVERY_DATE,
    STARTED_AT,
    FINISHED_AT,
    LOAD_STATUS,
    ROWS_LOADED,
    QUALITY_RUN_ID,
    ARCHIVE_STATUS,
    ODS_PROCESSED_AT,
    ERROR_MESSAGE
FROM AUDIT.INGESTION_AUDIT
ORDER BY STARTED_AT DESC;


-- Identify approved deliveries pending ODS processing.
-- Expected: zero rows after successful pipeline completion.

SELECT
    a.SOURCE_NAME,
    a.FILE_NAME,
    a.ATTEMPT_ID,
    a.ROWS_LOADED,
    q.BATCH_STATUS,
    a.ODS_PROCESSED_AT
FROM AUDIT.INGESTION_AUDIT a
JOIN AUDIT.FILE_QUALITY_AUDIT q
    ON a.QUALITY_RUN_ID = q.RUN_ID
   AND a.ATTEMPT_ID = q.ATTEMPT_ID
   AND a.SOURCE_NAME = q.SOURCE_NAME
   AND a.FILE_NAME = q.FILE_NAME
   AND a.FILE_KEY = q.FILE_KEY
WHERE a.LOAD_STATUS = 'LOADED'
  AND q.BATCH_STATUS IN ('PASSED', 'PARTIAL_SUCCESS')
  AND a.ODS_PROCESSED_AT IS NULL;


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
    BATCH_STATUS,
    CASE
        WHEN EXPECTED_ROWS = OBSERVED_ROWS
         AND VALID_ROWS + REJECTED_ROWS = OBSERVED_ROWS
        THEN 'PASS'
        ELSE 'FAIL'
    END AS RECONCILIATION_STATUS
FROM AUDIT.FILE_QUALITY_AUDIT
ORDER BY CHECKED_AT DESC;


-- Reconcile ingestion, manifest and quality audit counts.

SELECT
    a.SOURCE_NAME,
    a.FILE_NAME,
    a.ATTEMPT_ID,
    m.EXPECTED_ROWS,
    a.ROWS_LOADED,
    q.OBSERVED_ROWS,
    q.VALID_ROWS,
    q.REJECTED_ROWS,
    q.BATCH_STATUS,
    CASE
        WHEN m.EXPECTED_ROWS = a.ROWS_LOADED
         AND a.ROWS_LOADED = q.OBSERVED_ROWS
         AND q.VALID_ROWS + q.REJECTED_ROWS = a.ROWS_LOADED
        THEN 'PASS'
        ELSE 'FAIL'
    END AS RECONCILIATION_STATUS
FROM AUDIT.INGESTION_AUDIT a
JOIN AUDIT.FILE_QUALITY_AUDIT q
    ON a.QUALITY_RUN_ID = q.RUN_ID
   AND a.ATTEMPT_ID = q.ATTEMPT_ID
   AND a.SOURCE_NAME = q.SOURCE_NAME
   AND a.FILE_NAME = q.FILE_NAME
   AND a.FILE_KEY = q.FILE_KEY
LEFT JOIN CONFIG.FILE_MANIFEST m
    ON a.SOURCE_NAME = m.SOURCE_NAME
   AND a.FILE_NAME = m.FILE_NAME
   AND a.FILE_KEY = m.FILE_KEY
WHERE a.LOAD_STATUS = 'LOADED'
ORDER BY a.STARTED_AT DESC;


-- Reconcile rejected record counts with quality audit.

WITH REJECT_COUNTS AS (

    SELECT
        RUN_ID,
        SOURCE_NAME,
        FILE_NAME,
        FILE_KEY,
        COUNT(*) AS ACTUAL_REJECTS
    FROM AUDIT.REJECTED_RECORDS
    GROUP BY 1, 2, 3, 4

)

SELECT
    q.SOURCE_NAME,
    q.FILE_NAME,
    q.RUN_ID,
    q.REJECTED_ROWS,
    COALESCE(r.ACTUAL_REJECTS, 0) AS ACTUAL_REJECTS,
    CASE
        WHEN q.REJECTED_ROWS = COALESCE(r.ACTUAL_REJECTS, 0)
        THEN 'PASS'
        ELSE 'FAIL'
    END AS REJECTION_RECONCILIATION
FROM AUDIT.FILE_QUALITY_AUDIT q
LEFT JOIN REJECT_COUNTS r
    ON q.RUN_ID = r.RUN_ID
   AND q.SOURCE_NAME = r.SOURCE_NAME
   AND q.FILE_NAME = r.FILE_NAME
   AND q.FILE_KEY = r.FILE_KEY
ORDER BY q.CHECKED_AT DESC;


-- =====================================================
-- 7. Rejected Records
-- =====================================================

SELECT *
FROM AUDIT.REJECTED_RECORDS
ORDER BY REJECTED_AT DESC, FILE_ROW_NUMBER;


-- Rejection summary by source and error.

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


-- Daily rejection monitoring using New Zealand local time.

SELECT
    TO_DATE(
        CONVERT_TIMEZONE(
            'Pacific/Auckland',
            REJECTED_AT
        )
    ) AS REJECTION_DATE,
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
-- 10. ODS Historical and Incremental Validation
-- =====================================================

-- 10.1 SCD Type 2 record counts.
-- Only vehicles and charging stations use dbt snapshots.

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
FROM ODS.ODS_CHARGING_STATIONS;


-- 10.2 Vehicle snapshot history.

SELECT *
FROM ODS.ODS_VEHICLES
WHERE DBT_VALID_TO IS NOT NULL
ORDER BY DBT_VALID_FROM DESC;


-- 10.3 Charging station snapshot history.

SELECT *
FROM ODS.ODS_CHARGING_STATIONS
WHERE DBT_VALID_TO IS NOT NULL
ORDER BY DBT_VALID_FROM DESC;


-- 10.4 Duplicate current vehicle records.
-- Expected: zero rows.

SELECT
    ENTITY_ID,
    COUNT(*) AS CURRENT_RECORDS
FROM ODS.ODS_VEHICLES
WHERE DBT_VALID_TO IS NULL
GROUP BY ENTITY_ID
HAVING COUNT(*) > 1;


-- 10.5 Duplicate current charging station records.
-- Expected: zero rows.

SELECT
    ENTITY_ID,
    COUNT(*) AS CURRENT_RECORDS
FROM ODS.ODS_CHARGING_STATIONS
WHERE DBT_VALID_TO IS NULL
GROUP BY ENTITY_ID
HAVING COUNT(*) > 1;


-- 10.6 Invalid historical validity periods.
-- Expected: zero invalid records.

SELECT
    'ODS_VEHICLES' AS TABLE_NAME,
    COUNT(*) AS INVALID_RECORDS
FROM ODS.ODS_VEHICLES
WHERE DBT_VALID_FROM IS NULL
   OR DBT_VALID_TO < DBT_VALID_FROM

UNION ALL

SELECT
    'ODS_CHARGING_STATIONS',
    COUNT(*)
FROM ODS.ODS_CHARGING_STATIONS
WHERE DBT_VALID_FROM IS NULL
   OR DBT_VALID_TO < DBT_VALID_FROM;


-- 10.7 Territorial authority incremental validation.
-- Uses delete+insert with TA2026_V1_00 as the unique key.
-- Does not maintain SCD Type 2 validity timestamps.

SELECT
    COUNT(*) AS TOTAL_RECORDS,
    COUNT(DISTINCT TA2026_V1_00) AS DISTINCT_BUSINESS_KEYS,
    COUNT_IF(
        NULLIF(TRIM(TA2026_V1_00), '') IS NULL
    ) AS MISSING_BUSINESS_KEYS,
    CASE
        WHEN COUNT(*) = COUNT(DISTINCT TA2026_V1_00)
         AND COUNT_IF(
             NULLIF(TRIM(TA2026_V1_00), '') IS NULL
         ) = 0
        THEN 'PASS'
        ELSE 'FAIL'
    END AS VALIDATION_STATUS
FROM ODS.ODS_TERRITORIAL_AUTHORITY;


-- Duplicate territorial authority records.
-- Expected: zero rows.

SELECT
    TA2026_V1_00,
    COUNT(*) AS RECORD_COUNT
FROM ODS.ODS_TERRITORIAL_AUTHORITY
GROUP BY TA2026_V1_00
HAVING COUNT(*) > 1;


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

-- National KPIs.

SELECT *
FROM MARTS.FACT_NATIONAL_EV_SUMMARY;


-- Regional infrastructure analysis.

SELECT *
FROM MARTS.FACT_REGIONAL_EV_SUMMARY;


-- Historical EV adoption and infrastructure growth.

SELECT *
FROM MARTS.FACT_ANNUAL_EV_SUMMARY;


-- Assessment baseline:
-- Total hybrid and electric vehicles: 549661
-- Battery electric vehicles:         101721
-- Plug-in hybrid vehicles:            47141
-- Conventional hybrid vehicles:      400799
-- Total plug-in vehicles:            148862
-- Recorded charging stations:           634
-- Plug-in vehicles per station:       234.8
--
-- Historical analysis excludes 92 stations with
-- missing or future operational dates.
--
-- These baseline values will change as new deliveries
-- are processed.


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
