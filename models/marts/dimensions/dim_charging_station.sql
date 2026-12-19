
SELECT
    station_id,
    global_id,
    station_name,
    address,
    operator,
    owner,
    latitude,
    longitude,
    current_type,
    is_24_hours,
    has_charging_cost,
    has_car_park_cost,
    has_tourist_attraction,
    max_time_limit,
    connectors_list,
    CURRENT_TIMESTAMP() AS refreshed_at

FROM {{ ref('stg_charging_stations') }}
