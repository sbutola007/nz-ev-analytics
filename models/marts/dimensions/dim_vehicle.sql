
SELECT
    vehicle_id,
    make,
    model,
    submodel,
    vehicle_year,
    motive_power,
    alternative_motive_power,
    ev_category,
    is_plugin_vehicle,
    basic_colour,
    body_type,
    vehicle_type,
    vehicle_usage,
    industry_class,
    import_status,
    original_country,
    previous_country,
    number_of_seats,
    number_of_axles,
    CURRENT_TIMESTAMP() AS refreshed_at

FROM {{ ref('stg_vehicles') }}
