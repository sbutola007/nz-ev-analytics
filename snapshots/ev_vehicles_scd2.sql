
{% snapshot ev_vehicles_scd2 %}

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
    invalidate_hard_deletes=false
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
