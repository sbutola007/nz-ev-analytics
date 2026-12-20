{{ config(meta={'feed': 'TERRITORIAL_AUTHORITY'}) }}

copy into {{ this }} (
    WKT,
    TA2026_V1_00,
    TA2026_V1_00_NAME,
    TA2026_V1_00_NAME_ASCII,
    LAND_AREA_SQ_KM,
    AREA_SQ_KM,
    SHAPE_LENGTH,
    attempt_id,
    file_key,
    file_name,
    file_row_number,
    loaded_at
)
from (
    select
        t.$1,
        t.$2,
        t.$3,
        t.$4,
        t.$5,
        t.$6,
        t.$7,
        '__EV_ATTEMPT__',
        metadata$file_content_key,
        split_part(metadata$filename, '/', -1),
        metadata$file_row_number,
        metadata$start_scan_time
    from @__EV_STAGE__ t
)
files = ('__EV_FILE__')
file_format = (format_name = '__EV_FORMAT__')
on_error = 'ABORT_STATEMENT'
force = true
purge = false
