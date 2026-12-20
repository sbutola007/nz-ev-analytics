
{% set completion_sql %}

    UPDATE {{ target.database }}.AUDIT.INGESTION_AUDIT a

    SET ODS_PROCESSED_AT = CURRENT_TIMESTAMP()

    FROM {{ target.database }}.AUDIT.FILE_QUALITY_AUDIT q

    WHERE a.source_name = 'TERRITORIAL_AUTHORITY'
      AND a.load_status = 'LOADED'
      AND a.ods_processed_at IS NULL
      AND a.quality_run_id = q.run_id
      AND a.attempt_id = q.attempt_id
      AND a.source_name = q.source_name
      AND a.file_key = q.file_key
      AND a.file_name = q.file_name
      AND q.batch_status = 'PASSED'
      AND q.rejected_rows = 0
      AND q.valid_rows = a.rows_loaded
      AND EXISTS (
          SELECT 1
          FROM {{ target.database }}.ODS.ODS_TERRITORIAL_AUTHORITY r
          WHERE r.attempt_id = a.attempt_id
            AND r.file_key = a.file_key
            AND r.file_name = a.file_name
      )

{% endset %}

{{ config(
    schema='ODS',
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='TA2026_V1_00',
    transient=false,
    full_refresh=false,
    on_schema_change='fail',
    post_hook=completion_sql
) }}

WITH approved_deliveries AS (

    SELECT
        a.attempt_id,
        a.file_key,
        a.file_name,
        m.snapshot_date

    FROM {{ target.database }}.AUDIT.INGESTION_AUDIT a

    INNER JOIN {{ target.database }}.AUDIT.FILE_QUALITY_AUDIT q
        ON a.quality_run_id = q.run_id
        AND a.attempt_id = q.attempt_id
        AND a.source_name = q.source_name
        AND a.file_name = q.file_name
        AND a.file_key = q.file_key

    INNER JOIN {{ target.database }}.CONFIG.FILE_MANIFEST m
        ON a.source_name = m.source_name
        AND a.file_name = m.file_name
        AND a.file_key = m.file_key

    WHERE a.source_name = 'TERRITORIAL_AUTHORITY'
      AND a.load_status = 'LOADED'
      AND a.ods_processed_at IS NULL
      AND q.batch_status = 'PASSED'
      AND q.rejected_rows = 0
      AND q.valid_rows > 0
      AND q.valid_rows = a.rows_loaded
      AND q.valid_rows = m.expected_rows

    QUALIFY ROW_NUMBER() OVER (
        ORDER BY
            m.snapshot_date DESC,
            a.started_at DESC,
            a.attempt_id DESC
    ) = 1

)

SELECT
    d.snapshot_date AS source_snapshot_date,

    CAST(r.WKT AS VARCHAR(134217728)) AS WKT,

    r.TA2026_V1_00,
    r.TA2026_V1_00_NAME,
    r.TA2026_V1_00_NAME_ASCII,
    r.LAND_AREA_SQ_KM,
    r.AREA_SQ_KM,
    r.SHAPE_LENGTH,

    r.ATTEMPT_ID,
    r.FILE_KEY,
    r.FILE_NAME,
    r.FILE_ROW_NUMBER,
    r.LOADED_AT

FROM {{ ref('raw_territorial_authority') }} r

INNER JOIN approved_deliveries d
    ON r.attempt_id = d.attempt_id
    AND r.file_key = d.file_key
    AND r.file_name = d.file_name
