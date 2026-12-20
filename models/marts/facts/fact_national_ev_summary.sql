
WITH vehicles AS (

    SELECT
        COALESCE(SUM(f.vehicle_count), 0)
            AS total_vehicles,

        COALESCE(COUNT_IF(d.ev_category = 'BEV'), 0)
            AS bev_count,

        COALESCE(COUNT_IF(d.ev_category = 'PHEV'), 0)
            AS phev_count,

        COALESCE(COUNT_IF(d.ev_category = 'HEV'), 0)
            AS hev_count,

        COALESCE(SUM(f.plugin_vehicle_count), 0)
            AS plugin_vehicle_count

    FROM {{ ref('fact_vehicle_registration') }} f

    INNER JOIN {{ ref('dim_vehicle') }} d
        ON f.vehicle_id = d.vehicle_id

),

stations AS (

    SELECT
        COALESCE(SUM(charging_station_count), 0)
            AS charging_station_count

    FROM {{ ref('fact_charging_infrastructure') }}

)

SELECT
    v.*,
    s.charging_station_count,

    ROUND(
        v.plugin_vehicle_count /
        NULLIF(s.charging_station_count, 0),
        2
    ) AS vehicles_per_station,

    CURRENT_TIMESTAMP() AS refreshed_at

FROM vehicles v
CROSS JOIN stations s
