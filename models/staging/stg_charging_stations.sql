WITH source AS (

    SELECT *
    FROM {{ ref('ev_charging_stations_scd2') }}
    WHERE dbt_valid_to IS NULL

),

transformed AS (

    SELECT
        entity_id AS station_id,

        TRIM(payload:"GlobalID"::VARCHAR) AS global_id,
        TRIM(payload:"NAME"::VARCHAR) AS station_name,
        TRIM(payload:"ADDRESS"::VARCHAR) AS address,
        TRIM(payload:"OPERATOR"::VARCHAR) AS operator,
        TRIM(payload:"OWNER"::VARCHAR) AS owner,

        TRY_TO_DECIMAL(
            payload:"latitude"::VARCHAR, 18, 10
        ) AS latitude,

        TRY_TO_DECIMAL(
            payload:"longitude"::VARCHAR, 18, 10
        ) AS longitude,

        TRY_TO_NUMBER(
            payload:"numberOfConnectors"::VARCHAR
        ) AS number_of_connectors,

        TRY_TO_NUMBER(
            payload:"carParkCount"::VARCHAR
        ) AS car_park_count,

        UPPER(TRIM(
            payload:"currentType"::VARCHAR
        )) AS current_type,

        TRY_TO_DATE(
            payload:"dateFirstOperational"::VARCHAR,
            'DD/MM/YYYY'
        ) AS first_operational_date,

        TRY_TO_BOOLEAN(
            payload:"is24Hours"::VARCHAR
        ) AS is_24_hours,

        TRY_TO_BOOLEAN(
            payload:"hasChargingCost"::VARCHAR
        ) AS has_charging_cost,

        TRY_TO_BOOLEAN(
            payload:"hasCarparkCost"::VARCHAR
        ) AS has_car_park_cost,

        TRY_TO_BOOLEAN(
            payload:"hasTouristAttraction"::VARCHAR
        ) AS has_tourist_attraction,

        TRIM(payload:"maxTimeLimit"::VARCHAR)
            AS max_time_limit,

        payload:"connectorsList"::VARCHAR
            AS connectors_list,

        source_snapshot_date,
        dbt_valid_from

    FROM source

),

station_points AS (

    SELECT
        *,

        CASE
            WHEN latitude BETWEEN -90 AND 90
             AND longitude BETWEEN -180 AND 180
            THEN ST_MAKEPOINT(longitude, latitude)
        END AS station_geography

    FROM transformed

),

station_mapping AS (

    SELECT
        s.station_id,

        CASE
            WHEN COUNT(t.territorial_authority_code) = 1
            THEN MIN(t.territorial_authority_code)
        END AS territorial_authority_code

    FROM station_points s

    LEFT JOIN {{ ref('stg_territorial_authority') }} t
        ON ST_INTERSECTS(
            t.boundary_geography,
            s.station_geography
        )
        AND t.territorial_authority_code <> '999'

    GROUP BY s.station_id

)

SELECT
    s.* EXCLUDE (station_geography),
    m.territorial_authority_code

FROM station_points s

LEFT JOIN station_mapping m
    ON s.station_id = m.station_id