
SELECT
    station_id,

    TO_NUMBER(
        TO_CHAR(first_operational_date, 'YYYYMMDD')
    ) AS operational_date_key,

    territorial_authority_code,

    first_operational_date,

    1 AS charging_station_count,

    number_of_connectors,
    car_park_count,

    source_snapshot_date,
    CURRENT_TIMESTAMP() AS refreshed_at

FROM {{ ref('stg_charging_stations') }}
