
WITH vehicles AS (

    SELECT
        territorial_authority_code,
        SUM(vehicle_count) AS total_vehicles,
        SUM(plugin_vehicle_count) AS plugin_vehicles

    FROM {{ ref('fact_vehicle_registration') }}

    GROUP BY territorial_authority_code

),

charging AS (

    SELECT
        territorial_authority_code,
        SUM(charging_station_count) AS charging_stations,
        SUM(number_of_connectors) AS total_connectors

    FROM {{ ref('fact_charging_infrastructure') }}

    GROUP BY territorial_authority_code

)

SELECT
    t.territorial_authority_code,

    COALESCE(v.total_vehicles, 0) AS total_vehicles,
    COALESCE(v.plugin_vehicles, 0) AS plugin_vehicles,

    COALESCE(c.charging_stations, 0) AS charging_stations,
    COALESCE(c.total_connectors, 0) AS total_connectors,

    ROUND(
        100.0 * v.plugin_vehicles
        / NULLIF(v.total_vehicles, 0),
        2
    ) AS plugin_vehicle_percentage,

    ROUND(
        COALESCE(v.plugin_vehicles, 0)
        / NULLIF(c.charging_stations, 0),
        2
    ) AS plugin_vehicles_per_station,

    ROUND(
        COALESCE(v.plugin_vehicles, 0)
        / NULLIF(c.total_connectors, 0),
        2
    ) AS plugin_vehicles_per_connector,

    CURRENT_TIMESTAMP() AS refreshed_at

FROM {{ ref('dim_territorial_authority') }} t

LEFT JOIN vehicles v
    ON t.territorial_authority_code =
       v.territorial_authority_code

LEFT JOIN charging c
    ON t.territorial_authority_code =
       c.territorial_authority_code
