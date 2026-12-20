select
    trim(TA2026_V1_00) as territorial_authority_code,

    trim(TA2026_V1_00_NAME) as territorial_authority_name,

    trim(TA2026_V1_00_NAME_ASCII) as territorial_authority_name_ascii,

    try_to_decimal(LAND_AREA_SQ_KM, 18, 6)
        as land_area_sq_km,

    try_to_decimal(AREA_SQ_KM, 18, 6)
        as area_sq_km,

    try_to_decimal(SHAPE_LENGTH, 24, 6)
        as shape_length,

    to_geography(WKT) as boundary_geography,

    source_snapshot_date

from {{ ref('ods_territorial_authority') }}