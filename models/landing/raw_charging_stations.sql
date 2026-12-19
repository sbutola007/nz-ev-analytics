{{ config(
    feed='CHARGING_STATIONS',
    feed_format='EV_JSON'
) }}

copy into {{ this }} (
  payload,
  attempt_id, file_key, file_name, file_row_number, loaded_at
)
from (
  select t.$1,
         '__EV_ATTEMPT__', metadata$file_content_key,
         split_part(metadata$filename, '/', -1),
         metadata$file_row_number, metadata$start_scan_time
  from @{{ target.database }}.LANDING.EV_SOURCES t
)
files = ('__EV_FILE__')
file_format = (format_name = '{{ target.database }}.LANDING.EV_JSON')
on_error = 'ABORT_STATEMENT'
force = true
purge = false
