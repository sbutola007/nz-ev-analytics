{% set stamp = var('station_operators_stamp', '') | string %}
{% if stamp and not modules.re.fullmatch('[0-9]{4}-[0-9]{2}-[0-9]{2}', stamp) %}
  {{ exceptions.raise_compiler_error('Invalid station_operators_stamp') }}
{% endif %}
{% set delivery = ('demo_stations_' ~ stamp ~ '.csv') if stamp else '' %}
{{ config(feed='STATION_OPERATORS', feed_format='EV_CSV', delivery_file=delivery, enabled=(target.database | upper == 'NZ_EV_ANALYTICS_DEV')) }}

copy into {{ this }} (
  station_id, operator_name, updated_at,
  attempt_id, file_key, file_name, file_row_number, loaded_at
)
from (
  select t.$1, t.$2, t.$3,
         '__EV_ATTEMPT__', metadata$file_content_key,
         split_part(metadata$filename, '/', -1),
         metadata$file_row_number, metadata$start_scan_time
  from @{{ target.database }}.LANDING.EV_SOURCES t
)
files = ('__EV_FILE__')
file_format = (format_name = '{{ target.database }}.LANDING.EV_CSV')
on_error = 'ABORT_STATEMENT'
force = false
purge = false
