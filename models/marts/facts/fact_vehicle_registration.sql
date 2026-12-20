
SELECT
    vehicle_id,

    TO_NUMBER(
        TO_CHAR(registration_date, 'YYYYMMDD')
    ) AS registration_date_key,

    territorial_authority_code,

    registration_date,
    tla,
    postcode,

    cc_rating,
    gross_vehicle_mass,
    power_rating,
    fc_combined,
    fc_urban,
    fc_extra_urban,

    1 AS vehicle_count,

    CASE
        WHEN is_plugin_vehicle THEN 1
        ELSE 0
    END AS plugin_vehicle_count,

    source_snapshot_date,
    CURRENT_TIMESTAMP() AS refreshed_at

FROM {{ ref('stg_vehicles') }}
