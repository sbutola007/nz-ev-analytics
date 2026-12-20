
SELECT
    territorial_authority_code,
    territorial_authority_name,
    territorial_authority_name_ascii,
    land_area_sq_km,
    area_sq_km,
    source_snapshot_date,
    CURRENT_TIMESTAMP() AS refreshed_at

FROM {{ ref('stg_territorial_authority') }}

WHERE territorial_authority_code <> '999'
