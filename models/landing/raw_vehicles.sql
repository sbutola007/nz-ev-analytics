{% set stamp = var('vehicles_stamp', '') | string %}
{% if stamp and not modules.re.fullmatch('[0-9]{8}(_[0-9]{6})?', stamp) %}
  {{ exceptions.raise_compiler_error('Invalid vehicles_stamp') }}
{% endif %}
{% set delivery = ('vehicles_' ~ stamp ~ '.csv') if stamp else '' %}
{{ config(feed='VEHICLES', feed_format='EV_CSV', delivery_file=delivery) }}

copy into {{ this }} (
  "OBJECTID", "ALTERNATIVE_MOTIVE_POWER", "BASIC_COLOUR",
  "BODY_TYPE", "CC_RATING", "CHASSIS7",
  "CLASS", "ENGINE_NUMBER", "FIRST_NZ_REGISTRATION_YEAR",
  "FIRST_NZ_REGISTRATION_MONTH", "GROSS_VEHICLE_MASS", "HEIGHT",
  "IMPORT_STATUS", "INDUSTRY_CLASS", "INDUSTRY_MODEL_CODE",
  "MAKE", "MODEL", "MOTIVE_POWER",
  "MVMA_MODEL_CODE", "NUMBER_OF_AXLES", "NUMBER_OF_SEATS",
  "NZ_ASSEMBLED", "ORIGINAL_COUNTRY", "POWER_RATING",
  "PREVIOUS_COUNTRY", "ROAD_TRANSPORT_CODE", "SUBMODEL",
  "TLA", "POSTCODE", "TRANSMISSION_TYPE",
  "VDAM_WEIGHT", "VEHICLE_TYPE", "VEHICLE_USAGE",
  "VEHICLE_YEAR", "VIN11", "WIDTH",
  "SYNTHETIC_GREENHOUSE_GAS", "FC_COMBINED", "FC_URBAN",
  "FC_EXTRA_URBAN",
  attempt_id, file_key, file_name, file_row_number, loaded_at
)
from (
  select t.$1, t.$2, t.$3, t.$4, t.$5, t.$6, t.$7, t.$8,
  t.$9, t.$10, t.$11, t.$12, t.$13, t.$14, t.$15, t.$16,
  t.$17, t.$18, t.$19, t.$20, t.$21, t.$22, t.$23, t.$24,
  t.$25, t.$26, t.$27, t.$28, t.$29, t.$30, t.$31, t.$32,
  t.$33, t.$34, t.$35, t.$36, t.$37, t.$38, t.$39, t.$40,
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
