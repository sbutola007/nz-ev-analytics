{# Shared reconciliation used for an approved retry and a fresh delivery.
   No correlated subqueries. Count rejection entries separately from matched RAW rows. #}
{% macro ev_delivery_counts(raw, linked_sql) %}
with linked as (
 {{ linked_sql }}
), reject_keys as (
 select x.run_id,x.file_key,x.file_name,x.file_row_number,count(*) entries
 from AUDIT.REJECTED_RECORDS x
 join (select distinct run_id from linked) l on l.run_id=x.run_id
 group by x.run_id,x.file_key,x.file_name,x.file_row_number
), reject_totals as (
 select run_id,sum(entries) reject_count from reject_keys group by run_id
), raw_counts as (
 select l.attempt_id,l.file_key,l.file_name,l.run_id,
        count(r.file_name) raw_count,count(distinct r.file_row_number) unique_rows,
        count(x.run_id) matched_rejects
 from (select distinct attempt_id,file_key,file_name,run_id from linked) l
 left join {{ raw }} r on r.attempt_id=l.attempt_id and r.file_key=l.file_key and r.file_name=l.file_name
 left join reject_keys x on x.run_id=l.run_id and x.file_key=r.file_key
  and x.file_name=r.file_name and x.file_row_number=r.file_row_number
 group by l.attempt_id,l.file_key,l.file_name,l.run_id
)
select l.*,coalesce(r.raw_count,0) actual_raw,coalesce(r.unique_rows,0) actual_unique,
       coalesce(t.reject_count,0) actual_rejects,coalesce(r.matched_rejects,0) matched_rejects
from linked l
left join raw_counts r on r.attempt_id=l.attempt_id and r.file_key=l.file_key
 and r.file_name=l.file_name and r.run_id=l.run_id
left join reject_totals t on t.run_id=l.run_id
{% endmacro %}

{% macro ev_status() %}
case when coalesce(critical,true) or n<=0 or good+bad<>n or good<=0
       or pct is null or pct not between 0 and 100 or partial_ok is null
       or (bad>0 and (not partial_ok or 100*bad>pct*n)) then 'BLOCKED'
     when bad>0 then 'PARTIAL_SUCCESS' else 'PASSED' end
{% endmacro %}

{% macro ev_quality(feed=none) %}
{% if not execute %}{{ return('') }}{% endif %}
{% set feeds = ['VEHICLES', 'CHARGING_STATIONS'] if feed is none else [feed | upper] %}
{% for src in feeds %}
{% set vehicle=src=='VEHICLES' %}
{% if src not in ['VEHICLES','CHARGING_STATIONS'] or target.database|upper!='NZ_EV_ANALYTICS_DEV'
 or target.role|upper!='EV_DBT_DEV' or target.schema|upper!='LANDING' or flags.FULL_REFRESH %}
 {{ exceptions.raise_compiler_error('Use DEV LANDING and a supported feed without full refresh') }}
{% endif %}
{% do run_query('use database NZ_EV_ANALYTICS_DEV') %}
{% do run_query('use schema LANDING') %}
{% set raw='LANDING.RAW_' ~ src %}
{% set pending %}
 select a.attempt_id,a.file_name,a.quality_run_id,a.load_status,
        count(*) over(partition by a.file_name,a.file_key),
        a.file_key,
        coalesce(b.latest_loaded_at > a.started_at, false) as superseded
 from AUDIT.INGESTION_AUDIT a
 left join (
     select old.attempt_id, max(new.started_at) as latest_loaded_at
     from AUDIT.INGESTION_AUDIT old
     join AUDIT.INGESTION_AUDIT new
       on new.source_name=old.source_name and new.file_name=old.file_name
      and new.file_key is not null and new.file_key is distinct from old.file_key
      and new.started_at>old.started_at and new.load_status='LOADED'
     group by old.attempt_id
 ) b on b.attempt_id=a.attempt_id
 where a.source_name='{{ src }}'
 order by a.file_name,a.started_at,a.attempt_id
{% endset %}
{% set jobs=run_query(pending).rows %}
{% if not jobs|length %}{{ exceptions.raise_compiler_error('No ingestion for ' ~ src) }}{% endif %}
{% for job in jobs %}
 {% set aid=job[0] %}
 {% if job[3]=='BLOCKED' and job[6] %}
  {{ log('Historical blocked ingestion retained: ' ~ aid,info=true) }}
  {% continue %}
 {% endif %}
 {% if job[4]!=1 or job[3]!='LOADED' or job[5] is none or not modules.re.fullmatch('[A-Za-z0-9_.-]+',aid) %}
  {{ exceptions.raise_compiler_error('Review ingestion attempts for ' ~ job[1]) }}
 {% endif %}
 {% if job[2] is not none %}
  {% set linked %}
   select a.attempt_id,a.file_key,a.file_name,a.rows_loaded,q.run_id,q.batch_status,q.rejected_rows
   from AUDIT.INGESTION_AUDIT a
   join AUDIT.FILE_QUALITY_AUDIT q on q.run_id=a.quality_run_id and q.attempt_id=a.attempt_id
    and q.source_name=a.source_name and q.file_key=a.file_key and q.file_name=a.file_name
    and q.valid_rows+q.rejected_rows=a.rows_loaded and q.observed_rows=a.rows_loaded
   where a.attempt_id='{{ aid }}' and a.source_name='{{ src }}'
  {% endset %}
  {% set prior %}
   select max(batch_status) batch_status from ({{ ev_delivery_counts(raw,linked) }}) d
   having count(*)=1 and sum(case when rows_loaded=actual_raw and rows_loaded=actual_unique
     and rejected_rows=actual_rejects and rejected_rows=matched_rejects then 1 else 0 end)=1
  {% endset %}
  {% set prev=run_query(prior).rows %}
  {% if prev|length==1 and prev[0][0]=='BLOCKED' and job[6] %}
   {{ log('Historical blocked quality decision retained: ' ~ aid,info=true) }}
   {% continue %}
  {% endif %}
  {% if prev|length!=1 or prev[0][0] not in ['PASSED','PARTIAL_SUCCESS'] %}
   {{ exceptions.raise_compiler_error('Prior decision blocked or inconsistent. Review ' ~ aid) }}
  {% endif %}
  {{ log('Already approved ' ~ job[1],info=true) }}
 {% else %}
  {% set rid=('CSV-' ~ aid) if vehicle else (invocation_id ~ '-' ~ src ~ '-' ~ loop.index) %}
  {% set ctrl %}
   create or replace temporary table LANDING.EV16_CONTROL as
   select a.attempt_id,a.file_name,a.file_key,a.rows_loaded,a.csv_check,m.expected_rows,m.expected_distinct_ids,
    m.expected_plugins,m.snapshot_date,c.max_reject_percent pct,c.allow_partial_load partial_ok,
    c.notify_on_rejection notify_flag,r.rules
   from AUDIT.INGESTION_AUDIT a join CONFIG.FILE_MANIFEST m
    on m.file_name=a.file_name and m.source_name=a.source_name
    and m.file_key=a.file_key
   join CONFIG.INGESTION_CONFIG c on c.source_name=a.source_name and c.is_active
   cross join (
    select object_agg(rule_code,object_construct('params',rule_params,'action',severity)) rules
    from CONFIG.DQ_RULE_CONFIG where source_name='{{ src }}' and is_active
   ) r
   where a.attempt_id='{{ aid }}' and a.source_name='{{ src }}' and a.file_key is not null
    and a.quality_run_id is null and a.load_status='LOADED'
  {% endset %}
  {% do run_query(ctrl) %}
  {% set check %}
   select count(*),count_if(rules:ROW_COUNT:action::string='BLOCK'
    and rules:UNIQUE_REQUIRED_ID:action::string='BLOCK'
    and rules:UNIQUE_REQUIRED_ID:params:field::string='OBJECTID'
    and notify_flag is not null and expected_distinct_ids is not null
    {% if vehicle %}
    and csv_check:status::string='CHECKED' and csv_check:key::string=file_key
    and csv_check:rows::int=rows_loaded and csv_check:run_id::string='{{ rid }}'
    and csv_check:expected_columns::int=40 and csv_check:rejects::int>=0
    and array_size(object_keys(rules))=5 and snapshot_date is not null and rules:PLUGIN_COUNT:params:expected_from::string='expected_plugins'
    and expected_plugins between 0 and expected_rows
    and rules:PLUGIN_COUNT:action::string='CHECK_GAP'
    and rules:REGISTRATION_YEAR:action::string in ('REJECT_ROW','BLOCK')
    and rules:ALLOWED_POWER:action::string in ('REJECT_ROW','BLOCK')
    and rules:REGISTRATION_YEAR:params:"min"::int between 1 and year(snapshot_date)
    and rules:REGISTRATION_YEAR:params:max_from::string='snapshot_date'
    and is_array(rules:ALLOWED_POWER:params:"values") and array_size(rules:ALLOWED_POWER:params:"values")>0
    {% else %}
    and array_size(object_keys(rules))=3 and rules:MISSING_OPEN_DATE:action::string='WARN'
    and rules:MISSING_OPEN_DATE:params:field::string='dateFirstOperational'
    {% endif %}
   ) from LANDING.EV16_CONTROL
  {% endset %}
  {% set ok=run_query(check).rows[0] %}
  {% if ok[0]!=1 or ok[1]!=1 %}{{ exceptions.raise_compiler_error('Missing, duplicate or unsupported controls for ' ~ aid) }}{% endif %}
  {% set score %}
   create or replace temporary table LANDING.EV16_ROWS as
   with structural as (
    select r.*, {% if vehicle %} (x.file_row_number is not null) {% else %} false {% endif %} csv_bad
    from {{ raw }} r join LANDING.EV16_CONTROL c on r.file_name=c.file_name
      and r.file_key=c.file_key and r.attempt_id=c.attempt_id
    {% if vehicle %}
    left join AUDIT.REJECTED_RECORDS x on x.run_id='{{ rid }}' and x.file_key=r.file_key
     and x.file_name=r.file_name and x.file_row_number=r.file_row_number and x.error_category='CSV_PARSING'
    {% endif %}
   ), base as (
    select r.csv_bad,r.file_row_number, r.file_key actual_key,r.attempt_id actual_attempt,
    {% if vehicle %}
     nullif(trim(r.objectid),'') object_id,r.first_nz_registration_year observed_year,
     r.motive_power observed_power,false warn_open,
     case when r.csv_bad then false else not coalesce(regexp_like(trim(r.first_nz_registration_year),'[0-9]{4}') and
      try_to_number(trim(r.first_nz_registration_year)) between c.rules:REGISTRATION_YEAR:params:"min"::int
      and year(c.snapshot_date),false) end bad_year,
     case when r.csv_bad then false else not coalesce(array_contains(to_variant(upper(trim(r.motive_power))),c.rules:ALLOWED_POWER:params:"values"),false) end bad_power
    {% else %}
     nullif(trim(coalesce(r.payload:OBJECTID::string,r.payload:attributes:OBJECTID::string,r.payload:properties:OBJECTID::string)),'') object_id,
     null::varchar observed_year,null::varchar observed_power,
     nullif(trim(coalesce(r.payload:dateFirstOperational::string,r.payload:attributes:dateFirstOperational::string,
       r.payload:properties:dateFirstOperational::string)),'') is null warn_open,
     false bad_year,false bad_power
    {% endif %}
    from structural r cross join LANDING.EV16_CONTROL c
   )
   select *,case when csv_bad then 'CSV_COLUMN_ALIGNMENT' when object_id is null then 'MISSING_ID'
    when count(*) over(partition by object_id)>1 then 'DUPLICATE_ID'
    when bad_year and bad_power then 'REGISTRATION_YEAR + ALLOWED_POWER'
    when bad_year then 'REGISTRATION_YEAR' when bad_power then 'ALLOWED_POWER' end reason,
    not csv_bad and coalesce(upper(trim(observed_power)) in ('ELECTRIC','PLUGIN PETROL HYBRID'),false) plug
   from base
  {% endset %}
  {% do run_query(score) %}
  {% set decide %}
   create or replace temporary table LANDING.EV16_RESULT as
   with totals as (
    select count(*) n,count(distinct file_row_number) rn,count(distinct object_id) ids,
     count(reason) bad,count(case when reason is null then 1 end) good,
     count(case when plug then 1 end) plugs,count(case when plug and reason is null then 1 end) kept,
     count(case when warn_open then 1 end) warnings,
     count(case when bad_year then 1 end) years_bad,count(case when bad_power then 1 end) powers_bad,
     count(case when csv_bad then 1 end) shifts,
     min(actual_key) k1,max(actual_key) k2,min(actual_attempt) a1,max(actual_attempt) a2
    from LANDING.EV16_ROWS
   ), checks as (
    select c.*,t.*,(n<>expected_rows or n<>rows_loaded or n<>rn or ids<>n or ids<>expected_distinct_ids
     or k1<>file_key or k2<>file_key or a1<>attempt_id or a2<>attempt_id
     {% if vehicle %}
     or (years_bad>0 and rules:REGISTRATION_YEAR:action::string='BLOCK')
     or (powers_bad>0 and rules:ALLOWED_POWER:action::string='BLOCK')
     or shifts<>csv_check:rejects::int
     or expected_plugins-plugs not between 0 and shifts
     {% endif %}) critical
    from totals t cross join LANDING.EV16_CONTROL c
   )
   select *,{{ ev_status() }} decision from checks
  {% endset %}
  {% do run_query(decide) %}
  {% set new_linked %}
   select attempt_id,file_key,file_name,n,bad,'{{ rid }}' run_id
   from LANDING.EV16_RESULT
  {% endset %}
  {% set apply_sql %}
   execute immediate $$
   declare
    mismatch exception (-20016,'Quality write mismatch');
    affected integer;
    failures integer;
    outcome varchar;
   begin
    begin transaction;
    update AUDIT.INGESTION_AUDIT set quality_run_id='{{ rid }}'
     where attempt_id='{{ aid }}' and source_name='{{ src }}' and quality_run_id is null and load_status='LOADED';
    affected := sqlrowcount;
    if (affected<>1) then raise mismatch; end if;
    insert into AUDIT.REJECTED_RECORDS
     (run_id,file_name,file_key,file_row_number,object_id,observed_year,observed_power,reason,
      source_name,rejected_at,resolution_status,error_category,error_code,error_description)
     select '{{ rid }}',c.file_name,r.actual_key,r.file_row_number,r.object_id,r.observed_year,r.observed_power,r.reason,
            '{{ src }}',current_timestamp(),'OPEN','DATA_QUALITY',r.reason,'Failed validation: ' || r.reason
     from LANDING.EV16_ROWS r cross join LANDING.EV16_RESULT c where r.reason is not null and not r.csv_bad;
    insert into AUDIT.FILE_QUALITY_AUDIT
     (run_id,checked_at,file_name,file_key,expected_rows,observed_rows,distinct_ids,valid_rows,rejected_rows,
      expected_plugins,observed_plugins,batch_status,detail,
      attempt_id,source_name,threshold_pct,partial_allowed,rejection_pct,warning_count,
      approved_plugins,rules_applied,notification_status)
     select '{{ rid }}',current_timestamp(),file_name,file_key,expected_rows,n,ids,good,bad,
      expected_plugins,iff(expected_plugins is null,null,plugs),decision,
      concat('critical=',coalesce(critical::varchar,'unknown'),', warnings=',warnings::varchar,', structural rejects=',shifts::varchar),
      attempt_id,'{{ src }}',pct,partial_ok,round(100.00000000*bad/nullif(n,0),8),warnings,
      iff(expected_plugins is null,null,iff(decision='BLOCKED',0,kept)),
      {% if vehicle %}object_insert(rules,'CSV_COLUMN_ALIGNMENT',csv_check),{% else %}rules,{% endif %}
      iff(decision='BLOCKED' or (notify_flag and (bad>0 or warnings>0)),'PENDING','NOT_REQUIRED')
     from LANDING.EV16_RESULT;
    -- Quality only approves the delivery. dbt snapshot owns every ODS write.
    select iff(count(*)=1 and coalesce(sum(case when
       d.n=d.actual_raw and d.n=d.actual_unique
       and d.bad=d.actual_rejects and d.bad=d.matched_rejects
       and q.audit_count=1 then 1 else 0 end),0)=1,0,1) into :failures
    from ({{ ev_delivery_counts(raw,new_linked) }}) d
    cross join (select count(*) audit_count from AUDIT.FILE_QUALITY_AUDIT where run_id='{{ rid }}') q;
    if (failures<>0) then raise mismatch; end if;
    select decision into :outcome from LANDING.EV16_RESULT;
    commit;
    return outcome;
   exception when other then
    rollback;
    raise;
   end;
   $$
  {% endset %}
  {% set result=run_query(apply_sql).rows[0][0] %}
  {{ log(job[1] ~ ' ' ~ result ~ ' run=' ~ rid,info=true) }}
  {% if result not in ['PASSED','PARTIAL_SUCCESS'] %}{{ exceptions.raise_compiler_error('Review quality audit ' ~ rid) }}{% endif %}
 {% endif %}
{% endfor %}
{% endfor %}
{% endmacro %}

{% macro ev_check_threshold() %}
{% set cases %}
-- No source data needed. A passing test returns zero rows.
with examples as (
 select column1 n,column2 good,column3 bad,column4 pct,column5 partial_ok,column6 critical,column7 wanted
 from values (549665,549661,4,5,true,false,'PARTIAL_SUCCESS'),
 (100,95,5,5,true,false,'PARTIAL_SUCCESS'),(100,94,6,5,true,false,'BLOCKED'),
 (100,99,1,5,false,false,'BLOCKED'),(100,99,1,0,true,false,'BLOCKED'),
 (100,99,1,5,true,true,'BLOCKED'),(100,98,1,5,true,false,'BLOCKED'),
 (100,100,0,0,false,false,'PASSED'),(0,0,0,5,true,false,'BLOCKED')
), outcomes as (select *,{{ ev_status() }} actual from examples)
select * from outcomes where actual<>wanted
{% endset %}
{% if execute %}
 {% if run_query(cases).rows|length > 0 %}
  {{ exceptions.raise_compiler_error('Threshold self-test failed') }}
 {% endif %}
 {{ log('9 threshold cases passed', info=true) }}
{% endif %}
{% endmacro %}
