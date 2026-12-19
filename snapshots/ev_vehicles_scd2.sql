
{% snapshot ev_vehicles_scd2 %}

{% set completion_sql %}

    UPDATE {{ target.database }}.AUDIT.INGESTION_AUDIT a

    SET ODS_PROCESSED_AT = CURRENT_TIMESTAMP()

    FROM {{ target.database }}.AUDIT.FILE_QUALITY_AUDIT q,
         {{ target.database }}.CONFIG.FILE_MANIFEST m

    WHERE a.source_name = 'VEHICLES'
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
          FROM {{ target.database }}.LANDING.RAW_VEHICLES r
          WHERE r.attempt_id = a.attempt_id
            AND r.file_key = a.file_key
            AND r.file_name = a.file_name
      )

{% endset %}

{{ config(
    target_database=target.database,
    target_schema='ODS',
    alias='ODS_VEHICLES',
    unique_key='ENTITY_ID',
    strategy='check',
    check_cols=[
        'ALTERNATIVE_MOTIVE_POWER',
        'BASIC_COLOUR',
        'BODY_TYPE',
        'CC_RATING',
        'CHASSIS7',
        'CLASS',
        'ENGINE_NUMBER',
        'FIRST_NZ_REGISTRATION_YEAR',
        'FIRST_NZ_REGISTRATION_MONTH',
        'GROSS_VEHICLE_MASS',
        'HEIGHT',
        'IMPORT_STATUS',
        'INDUSTRY_CLASS',
        'INDUSTRY_MODEL_CODE',
        'MAKE',
        'MODEL',
        'MOTIVE_POWER',
        'MVMA_MODEL_CODE',
        'NUMBER_OF_AXLES',
        'NUMBER_OF_SEATS',
        'NZ_ASSEMBLED',
        'ORIGINAL_COUNTRY',
        'POWER_RATING',
        'PREVIOUS_COUNTRY',
        'ROAD_TRANSPORT_CODE',
        'SUBMODEL',
        'TLA',
        'POSTCODE',
        'TRANSMISSION_TYPE',
        'VDAM_WEIGHT',
        'VEHICLE_TYPE',
        'VEHICLE_USAGE',
        'VEHICLE_YEAR',
        'VIN11',
        'WIDTH',
        'SYNTHETIC_GREENHOUSE_GAS',
        'FC_COMBINED',
        'FC_URBAN',
        'FC_EXTRA_URBAN'
    ],
    invalidate_hard_deletes=false,
    post_hook=completion_sql
) }}

{{ ev_history_input(
    'VEHICLES',
    source('ev_history_landing', 'raw_vehicles'),
    source('ev_history_audit', 'ingestion_audit'),
    source('ev_history_audit', 'file_quality_audit'),
    source('ev_history_config', 'file_manifest'),
    source('ev_history_audit', 'rejected_records'),
    "nullif(trim(o.objectid), '')"
) }}

{% endsnapshot %}
