-- =====================================================
-- 09. Configuration Seed Data
-- Project: NZ EV Analytics
-- =====================================================

USE ROLE ACCOUNTADMIN;
USE DATABASE NZ_EV_ANALYTICS_DEV;
USE SCHEMA CONFIG;


-- =====================================================
-- 1. Ingestion Configuration
-- =====================================================

MERGE INTO INGESTION_CONFIG T
USING (
    SELECT
        COLUMN1 AS SOURCE_NAME,
        COLUMN2 AS FILENAME_REGEX,
        COLUMN3 AS STAGE_NAME,
        COLUMN4 AS FORMAT_NAME,
        COLUMN5 AS TARGET_TABLE,
        COLUMN6 AS IS_ACTIVE,
        COLUMN7 AS MAX_REJECT_PERCENT,
        COLUMN8 AS ALLOW_PARTIAL_LOAD,
        COLUMN9 AS NOTIFY_ON_REJECTION,
        COLUMN10 AS DELIVERY_FREQUENCY,
        NULL::TIME AS EXPECTED_BY_TIME
    FROM VALUES
    (
        'CHARGING_STATIONS',
        '^charging_stations_[0-9]{8}(_[0-9]{6})?[.]json$',
        'EV_SOURCES',
        'EV_JSON',
        'RAW_CHARGING_STATIONS',
        TRUE, 0.000000, FALSE, TRUE, 'ON_DEMAND'
    ),
    (
        'TERRITORIAL_AUTHORITY',
        '^territorial_authority_[0-9]{8}(_[0-9]{6})?[.]csv$',
        'EV_SOURCES',
        'EV_CSV',
        'RAW_TERRITORIAL_AUTHORITY',
        TRUE, 0.000000, FALSE, TRUE, 'ON_DEMAND'
    ),
    (
        'VEHICLES',
        '^vehicles_[0-9]{8}(_[0-9]{6})?[.]csv$',
        'EV_SOURCES',
        'EV_CSV',
        'RAW_VEHICLES',
        TRUE, 5.000000, TRUE, TRUE, 'ON_DEMAND'
    )
) S
ON T.SOURCE_NAME = S.SOURCE_NAME

WHEN MATCHED THEN UPDATE ALL BY NAME
WHEN NOT MATCHED THEN INSERT ALL BY NAME;


-- =====================================================
-- 2. File Manifest
-- =====================================================

MERGE INTO FILE_MANIFEST T
USING (
    SELECT
        COLUMN1 AS SOURCE_NAME,
        COLUMN2 AS FILE_NAME,
        TO_DATE(COLUMN3) AS SNAPSHOT_DATE,
        COLUMN4 AS EXPECTED_ROWS,
        COLUMN5 AS EXPECTED_DISTINCT_IDS,
        COLUMN6 AS EXPECTED_PLUGINS,
        COLUMN7 AS EVIDENCE_SOURCE,
        COLUMN8 AS FILE_KEY
    FROM VALUES
    (
        'CHARGING_STATIONS',
        'charging_stations_20260531.json',
        '2026-05-31',
        634,
        634,
        NULL,
        'AUTO_STAGE_PROFILE',
        'fc383c813c661d74e5bae50a33b5da35'
    ),
    (
        'TERRITORIAL_AUTHORITY',
        'territorial_authority_20260101.csv',
        '2026-01-01',
        68,
        68,
        NULL,
        'AUTO_STAGE_PROFILE',
        'cdb9dcf87c05058cd2241ef2c1854648-6'
    ),
    (
        'VEHICLES',
        'vehicles_20260531.csv',
        '2026-05-31',
        549665,
        549665,
        148862,
        'AUTO_STAGE_PROFILE',
        'becf4b73a097c6e375741dd7caaea047-9'
    )
) S
ON T.SOURCE_NAME = S.SOURCE_NAME
AND T.FILE_NAME = S.FILE_NAME
AND T.SNAPSHOT_DATE = S.SNAPSHOT_DATE

WHEN MATCHED THEN UPDATE ALL BY NAME
WHEN NOT MATCHED THEN INSERT ALL BY NAME;


-- =====================================================
-- 3. Data Quality Rules
-- =====================================================

MERGE INTO DQ_RULE_CONFIG T
USING (
    SELECT
        COLUMN1 AS SOURCE_NAME,
        COLUMN2 AS RULE_CODE,
        PARSE_JSON(COLUMN3) AS RULE_PARAMS,
        COLUMN4 AS SEVERITY,
        COLUMN5 AS IS_ACTIVE
    FROM VALUES
    (
        'CHARGING_STATIONS',
        'MISSING_OPEN_DATE',
        '{"field":"dateFirstOperational"}',
        'WARN',
        TRUE
    ),
    (
        'CHARGING_STATIONS',
        'ROW_COUNT',
        '{}',
        'BLOCK',
        TRUE
    ),
    (
        'CHARGING_STATIONS',
        'UNIQUE_REQUIRED_ID',
        '{"field":"OBJECTID"}',
        'BLOCK',
        TRUE
    ),
    (
        'VEHICLES',
        'ALLOWED_POWER',
        '{"values":["ELECTRIC","PLUGIN PETROL HYBRID","PETROL HYBRID"]}',
        'REJECT_ROW',
        TRUE
    ),
    (
        'VEHICLES',
        'PLUGIN_COUNT',
        '{"expected_from":"expected_plugins"}',
        'CHECK_GAP',
        TRUE
    ),
    (
        'VEHICLES',
        'REGISTRATION_YEAR',
        '{"max_from":"snapshot_date","min":2015}',
        'REJECT_ROW',
        TRUE
    ),
    (
        'VEHICLES',
        'ROW_COUNT',
        '{}',
        'BLOCK',
        TRUE
    ),
    (
        'VEHICLES',
        'UNIQUE_REQUIRED_ID',
        '{"field":"OBJECTID"}',
        'BLOCK',
        TRUE
    )
) S
ON T.SOURCE_NAME = S.SOURCE_NAME
AND T.RULE_CODE = S.RULE_CODE

WHEN MATCHED THEN UPDATE ALL BY NAME
WHEN NOT MATCHED THEN INSERT ALL BY NAME;


-- =====================================================
-- 4. Configuration Verification
-- =====================================================

SELECT * FROM INGESTION_CONFIG
ORDER BY SOURCE_NAME;

SELECT * FROM FILE_MANIFEST
ORDER BY SOURCE_NAME, SNAPSHOT_DATE;

SELECT * FROM DQ_RULE_CONFIG
ORDER BY SOURCE_NAME, RULE_CODE;
