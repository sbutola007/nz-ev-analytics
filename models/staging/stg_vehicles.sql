WITH source AS (

    SELECT *
    FROM {{ ref('ev_vehicles_scd2') }}
    WHERE dbt_valid_to IS NULL

),

transformed AS (

    SELECT
        entity_id AS vehicle_id,

        UPPER(TRIM(make)) AS make,
        UPPER(TRIM(model)) AS model,
        UPPER(TRIM(submodel)) AS submodel,

        TRY_TO_NUMBER(vehicle_year) AS vehicle_year,

        UPPER(TRIM(motive_power)) AS motive_power,
        UPPER(TRIM(alternative_motive_power))
            AS alternative_motive_power,

        UPPER(TRIM(basic_colour)) AS basic_colour,
        UPPER(TRIM(body_type)) AS body_type,
        UPPER(TRIM(vehicle_type)) AS vehicle_type,
        UPPER(TRIM(vehicle_usage)) AS vehicle_usage,
        UPPER(TRIM(industry_class)) AS industry_class,
        UPPER(TRIM(import_status)) AS import_status,

        TRY_TO_NUMBER(first_nz_registration_year)
            AS registration_year,

        TRY_TO_NUMBER(first_nz_registration_month)
            AS registration_month,

        TRY_TO_DATE(
            first_nz_registration_year || '-' ||
            LPAD(first_nz_registration_month, 2, '0') || '-01',
            'YYYY-MM-DD'
        ) AS registration_date,

        UPPER(TRIM(tla)) AS tla,
        TRIM(postcode) AS postcode,

        UPPER(TRIM(original_country)) AS original_country,
        UPPER(TRIM(previous_country)) AS previous_country,

        TRY_TO_NUMBER(number_of_seats) AS number_of_seats,
        TRY_TO_NUMBER(number_of_axles) AS number_of_axles,
        TRY_TO_NUMBER(cc_rating) AS cc_rating,
        TRY_TO_NUMBER(gross_vehicle_mass) AS gross_vehicle_mass,
        TRY_TO_DECIMAL(power_rating, 18, 2) AS power_rating,

        TRY_TO_DECIMAL(fc_combined, 10, 2) AS fc_combined,
        TRY_TO_DECIMAL(fc_urban, 10, 2) AS fc_urban,
        TRY_TO_DECIMAL(fc_extra_urban, 10, 2) AS fc_extra_urban,

        source_snapshot_date,
        dbt_valid_from

    FROM source

)

SELECT
    v.*,
    t.territorial_authority_code,
    CASE
        WHEN motive_power = 'ELECTRIC'
            THEN 'BEV'
        WHEN motive_power = 'PLUGIN PETROL HYBRID'
            THEN 'PHEV'
        WHEN motive_power = 'PETROL HYBRID'
            THEN 'HEV'
        ELSE 'OTHER'
    END AS ev_category,

    CASE
        WHEN motive_power IN (
            'ELECTRIC',
            'PLUGIN PETROL HYBRID'
        ) THEN TRUE
        ELSE FALSE
    END AS is_plugin_vehicle

FROM transformed v

LEFT JOIN {{ ref('stg_territorial_authority') }} t
    ON v.tla =
       UPPER(TRIM(t.territorial_authority_name_ascii))
    AND t.territorial_authority_code <> '999'