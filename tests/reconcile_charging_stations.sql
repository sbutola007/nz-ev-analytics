with landed as (
  select file_name, count(*) as rows_landed, count(distinct file_row_number) as row_numbers,
         count(distinct attempt_id) as attempts, count(distinct file_key) as versions
  from {{ ref('raw_charging_stations') }} group by file_name
), manifest as (
  select file_name, count(*) as matches, max(expected_rows) as expected
  from {{ target.database }}.CONFIG.FILE_MANIFEST
  where source_name='CHARGING_STATIONS' group by file_name
)
select l.*, m.matches, m.expected from landed l left join manifest m using(file_name)
where coalesce(matches,0) <> 1 or expected is null or rows_landed <> expected
   or row_numbers <> expected or attempts <> 1 or versions <> 1
