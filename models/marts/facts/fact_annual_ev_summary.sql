WITH vehicles AS (
    SELECT
        YEAR(registration_date) AS reporting_year,
        SUM(plugin_vehicle_count) AS new_plugin_vehicles
    FROM {{ ref('fact_vehicle_registration') }}
    GROUP BY 1
),

stations AS (
    SELECT
        YEAR(first_operational_date) AS reporting_year,
        SUM(charging_station_count) AS new_charging_stations
    FROM {{ ref('fact_charging_infrastructure') }}
    WHERE first_operational_date <= source_snapshot_date
    GROUP BY 1
),

annual_summary AS (
    SELECT
        COALESCE(v.reporting_year, s.reporting_year)
            AS reporting_year,
        COALESCE(v.new_plugin_vehicles, 0)
            AS new_plugin_vehicles,
        COALESCE(s.new_charging_stations, 0)
            AS new_charging_stations
    FROM vehicles v
    FULL OUTER JOIN stations s
        ON v.reporting_year = s.reporting_year
),

cumulative_summary AS (
    SELECT
        *,
        SUM(new_plugin_vehicles) OVER (
            ORDER BY reporting_year
        ) AS cumulative_plugin_vehicles,

        SUM(new_charging_stations) OVER (
            ORDER BY reporting_year
        ) AS cumulative_charging_stations
    FROM annual_summary
)

SELECT
    *,
    ROUND(
        cumulative_plugin_vehicles /
        NULLIF(cumulative_charging_stations, 0),
        2
    ) AS plugin_vehicles_per_station,

    CURRENT_TIMESTAMP() AS refreshed_at

FROM cumulative_summary