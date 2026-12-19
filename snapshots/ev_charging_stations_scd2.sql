
{% snapshot ev_charging_stations_scd2 %}

{% set completion_sql %}

    UPDATE {{ target.database }}.AUDIT.INGESTION_AUDIT a

    SET ODS_PROCESSED_AT = CURRENT_TIMESTAMP()

    FROM {{ target.database }}.AUDIT.FILE_QUALITY_AUDIT q,
         {{ target.database }}.CONFIG.FILE_MANIFEST m

    WHERE a.source_name = 'CHARGING_STATIONS'
      AND a.load_status = 'LOADED'
      AND a.ods_processed_at IS NULL

      AND a.quality_run_id = q.run_id
      AND a.attempt_id = q.attempt_id
      AND a.source_name = q.source_name
      AND a.file_key = q.file_key
      AND a.file_name = q.file_name

      AND a.source_name = m.source_name
      AND a.file_name = m.file_name
      AND a.file_key = m.file_key

      AND q.batch_status IN ('PASSED', 'PARTIAL_SUCCESS')
      AND q.valid_rows > 0
      AND q.rejected_rows >= 0
      AND q.valid_rows + q.rejected_rows = a.rows_loaded
      AND a.rows_loaded = q.observed_rows
      AND a.rows_loaded = m.expected_rows
      AND m.snapshot_date IS NOT NULL

      AND EXISTS (
          SELECT 1
          FROM {{ target.database }}.LANDING.RAW_CHARGING_STATIONS r
          WHERE r.attempt_id = a.attempt_id
            AND r.file_key = a.file_key
            AND r.file_name = a.file_name
      )

{% endset %}

{{ config(
    target_database=target.database,
    target_schema='ODS',
    alias='ODS_CHARGING_STATIONS',
    unique_key='ENTITY_ID',
    strategy='check',
    check_cols=['PAYLOAD'],
    invalidate_hard_deletes=false,
    post_hook=completion_sql
) }}

{{ ev_history_input(
    'CHARGING_STATIONS',
    source('ev_history_landing', 'raw_charging_stations'),
    source('ev_history_audit', 'ingestion_audit'),
    source('ev_history_audit', 'file_quality_audit'),
    source('ev_history_config', 'file_manifest'),
    source('ev_history_audit', 'rejected_records'),
    "nullif(trim(coalesce(
        o.payload:OBJECTID::string,
        o.payload:attributes:OBJECTID::string,
        o.payload:properties:OBJECTID::string
    )), '')"
) }}

{% endsnapshot %}
