
{% snapshot ev_charging_stations_scd2 %}

{{ config(
    target_database=target.database,
    target_schema='ODS',
    alias='ODS_CHARGING_STATIONS',
    unique_key='ENTITY_ID',
    strategy='check',
    check_cols=['PAYLOAD'],
    invalidate_hard_deletes=false
) }}

{{ ev_history_input(
    'CHARGING_STATIONS',
    source('ev_history_landing', 'raw_charging_stations'),
    source('ev_history_audit', 'ingestion_audit'),
    source('ev_history_audit', 'file_quality_audit'),
    source('ev_history_config', 'file_manifest'),
    source('ev_history_audit', 'rejected_records'),
    "nullif(trim(coalesce(o.payload:OBJECTID::string,
        o.payload:attributes:OBJECTID::string,
        o.payload:properties:OBJECTID::string)), '')"
) }}

{% endsnapshot %}
