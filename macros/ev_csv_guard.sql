{# Shared by the preview and the real materialization. No dbt hooks. #}
{% macro ev_csv_stop(db,aid,code,trial=false) %}
 {% if aid %}
  {% do run_query("update " ~ ev_csv_relation(db,"INGESTION_AUDIT",trial) ~ " set load_status='BLOCKED',finished_at=current_timestamp(),rows_loaded=0,error_message='" ~ code ~ "',csv_check=object_construct('status','BLOCKED','code','" ~ code ~ "') where attempt_id='" ~ aid ~ "' and load_status='STARTED'") %}
 {% endif %}
 {{ exceptions.raise_compiler_error(code ~ ' — CSV stopped before COPY. Check the log and source contract.') }}
{% endmacro %}

{% macro ev_csv_preview(file='vehicles_20260531.csv',feed='VEHICLES') %}
 {% if execute %}
  {% set db=target.database|upper %}
  {% set src=feed|upper %}
  {% if db!='NZ_EV_ANALYTICS_DEV' or target.role|upper!='EV_DBT_DEV' or
     src not in ['VEHICLES','STATION_OPERATORS'] or not modules.re.fullmatch('[a-z_]+[0-9][0-9_-]*[.]csv',file) %}
   {{ exceptions.raise_compiler_error('Use DEV with a valid CSV basename and feed') }}
  {% endif %}
  {% do ev_csv_guard(db,src,file,none,none) %}
 {% endif %}
{% endmacro %}

{% macro ev_csv_guard(db,src,file,expected,aid,trial=false) %}
 {% if db!='NZ_EV_ANALYTICS_DEV' or src not in ['VEHICLES','STATION_OPERATORS'] or
       not modules.re.fullmatch('[a-z_]+[0-9][0-9_-]*[.]csv',file) %}
  {{ exceptions.raise_compiler_error('CSV guard is installed for DEV CSV feeds only') }}
 {% endif %}
 {% set schema=db ~ '.LANDING.' %}
 {% set stage='@' ~ schema ~ 'EV_SOURCES/' ~ file %}
 {% set width=40 if src=='VEHICLES' else 3 %}
 {% set meta=['ATTEMPT_ID','FILE_KEY','FILE_NAME','FILE_ROW_NUMBER','LOADED_AT'] %}
 {% set cols=run_query("select column_name from " ~ db ~ ".information_schema.columns where table_schema='LANDING' and table_name='RAW_" ~ src ~ "' order by ordinal_position").columns[0].values()|list %}
 {% if cols|length!=width+5 or cols[width:]!=meta or cols[:width]!=ev_csv_contract(src) %}
  {% do ev_csv_stop(db,aid,'TARGET_MAPPING_MISMATCH',trial) %}
 {% endif %}
 {% set input_fmt="(file_format=>'" ~ schema ~ "EV_RAW_LINE_V1')" %}
 {% set hdr %}
  select metadata$file_content_key, to_json({{ schema }}EV_CSV_LINE_V1(t.$1,true))
  from {{ stage }} {{ input_fmt }} t where metadata$file_row_number=1
    and split_part(metadata$filename,'/',-1)='{{ file }}'
 {% endset %}
 {% set h=run_query(hdr).rows %}
 {% if h|length!=1 or not h[0][0] %}{% do ev_csv_stop(db,aid,'MISSING_OR_AMBIGUOUS_HEADER',trial) %}{% endif %}
 {% set header=fromjson(h[0][1]) %}
 {% if header.get('names',[])!=cols[:width] or header.get('parsed')!=width %}
  {% set diff=[] %}
  {% for col in cols[:width] %}
   {% if header.get('names',[])|length<=loop.index0 or header.names[loop.index0]!=col %}
    {% do diff.append(loop.index|string ~ '=' ~ col) %}
    {{ log('Header position ' ~ loop.index ~ ' expected ' ~ col,info=true) }}
   {% endif %}
  {% endfor %}
  {% do ev_csv_stop(db,aid,'CSV_HEADER_MISMATCH expected=' ~ width ~ ' received=' ~ (header.get('names',[])|length) ~ ' required positions ' ~ (diff|join(',')),trial) %}
 {% endif %}
 {{ log(file ~ ': header matches all ' ~ width ~ ' ordered source columns',info=true) }}
 {% set key=h[0][0]|string|replace("'","''") %}
 {% set tmp=schema ~ 'EV19_' ~ (invocation_id|replace('-','')) %}
 {% set body %}
  create or replace temporary table {{ tmp }} as
  select metadata$file_row_number-1 as seq_no,metadata$file_content_key as k,
         {{ schema }}EV_CSV_LINE_V1(t.$1,false) as evidence
  from {{ stage }} {{ input_fmt }} t
  where metadata$file_row_number>1 and split_part(metadata$filename,'/',-1)='{{ file }}'
 {% endset %}
 {% do run_query(body) %}
 {% set stats %}
  select count(*),count(distinct seq_no),max(seq_no),
    count(case when evidence:error is not null or k is null or k<>'{{ key }}' then 1 end),
    count(case when evidence:width::int<>{{ width }} or evidence:parsed::int<>{{ width }}
       or array_size(evidence:escaped)>0 then 1 end)
  from {{ tmp }}
 {% endset %}
 {% set s=run_query(stats).rows[0] %}
 {% if not s[0] or s[0]!=s[1] or s[0]!=s[2] or s[3] or (expected is not none and expected!=s[0]) %}
  {{ log('Data rows=' ~ s[0] ~ ' boundary or key errors=' ~ s[3],info=true) }}
  {% do ev_csv_stop(db,aid,'CSV_UNSAFE_RECORDS_OR_COUNT observed=' ~ s[0] ~ ' unsafe=' ~ s[3],trial) %}
 {% endif %}
 {# Compare native row boundaries with physical lines before trusting the recorded positions. #}
 {% set mapped=tmp ~ '_MAP' %}
 {% set mapping %}
  create or replace temporary table {{ mapped }} as
  with native as (
    select row_number() over(order by metadata$file_row_number) as seq_no,
      metadata$file_row_number as rn,metadata$file_content_key as nk,t.$1::varchar as native_id
      {% if src=='VEHICLES' %}, t.$8::varchar as engine {% endif %}
    from {{ stage }} (file_format=>'{{ schema }}EV_CSV') t
    where split_part(metadata$filename,'/',-1)='{{ file }}'
  )
  select p.seq_no,p.k,n.rn,p.evidence:id::varchar as object_id,
    p.evidence:width::int as literal_width,p.evidence:parsed::int as observed_width,
    case when array_size(p.evidence:escaped)>0 then 'ESCAPED_DELIMITER'
         when p.evidence:width::int<>{{ width }} then 'FIELD_COUNT_MISMATCH' end as issue,
    array_to_string(p.evidence:escaped,',') as positions,
    (n.rn is null or p.seq_no is null or n.nk is distinct from p.k
      or coalesce(n.native_id,'')<>coalesce(p.evidence:id::varchar,'')
      {% if src=='VEHICLES' %}
      or (array_contains(to_variant(8),p.evidence:escaped) and
          coalesce(n.engine,'')=coalesce(p.evidence:engine::varchar,''))
      {% endif %}) as unsafe
  from {{ tmp }} p full outer join native n on n.seq_no=p.seq_no
 {% endset %}
 {% do run_query(mapping) %}
 {% set ck=run_query('select count(*),count(distinct rn),count(case when unsafe then 1 end),count(issue) from ' ~ mapped).rows[0] %}
 {% if ck[0]!=s[0] or ck[1]!=s[0] or ck[2] or ck[3]!=s[4] %}
  {% do ev_csv_stop(db,aid,'CSV_NATIVE_PARSER_DISAGREEMENT',trial) %}
 {% endif %}
 {{ log('CSV rows=' ~ s[0] ~ ' structural exceptions=' ~ s[4],info=true) }}
 {% if s[4] %}
  {% for r in run_query('select rn,issue,literal_width,observed_width,positions from ' ~ mapped ~ ' where issue is not null order by rn limit 10').rows %}
   {{ log('File row ' ~ r[0] ~ ' ' ~ r[1] ~ ' source=' ~ r[2] ~ ' parsed=' ~ r[3] ~ ' escape after field ' ~ r[4],info=true) }}
  {% endfor %}
 {% endif %}
 {% if aid %}
  {% set policy=run_query("select max_reject_percent,allow_partial_load from " ~ db ~ ".CONFIG.INGESTION_CONFIG where source_name='" ~ src ~ "' and is_active").rows %}
  {% if policy|length!=1 or policy[0][0] is none or policy[0][0]<0 or policy[0][0]>100 or policy[0][1] is none %}
   {% do ev_csv_stop(db,aid,'INVALID_CSV_POLICY',trial) %}
  {% endif %}
  {% if s[4] %}
   {% set quarantine %}
    insert into {{ ev_csv_relation(db,"REJECTED_RECORDS",trial) }}
     (run_id,file_name,file_key,file_row_number,object_id,reason,error_category,error_code,
      error_description,expected_columns,observed_columns,source_name,rejected_at,resolution_status)
    select 'CSV-{{ aid }}','{{ file }}',k,rn,object_id,'CSV_COLUMN_ALIGNMENT','CSV_PARSING',issue,
     iff(issue='ESCAPED_DELIMITER','Unquoted delimiter escaped after field '||positions,
         'Source width differs from contract')||'. Literal fields='||literal_width::varchar,{{ width }},observed_width,
     '{{ src }}',current_timestamp(),'OPEN'
    from {{ mapped }} where issue is not null
   {% endset %}
   {% do run_query(quarantine) %}
  {% endif %}
  {% if s[4] and (src!='VEHICLES' or not policy[0][1] or s[4]==s[0] or 100*s[4]>policy[0][0]*s[0]) %}
   {% do ev_csv_stop(db,aid,'CSV_REJECTION_LIMIT',trial) %}
  {% endif %}
  {% set save %}
   update {{ ev_csv_relation(db,"INGESTION_AUDIT",trial) }} set csv_check=object_construct(
    'status','CHECKED','key','{{ key }}','rows',{{ s[0] }},'rejects',{{ s[4] }},
    'expected_columns',{{ width }},'run_id','CSV-{{ aid }}')
   where attempt_id='{{ aid }}' and load_status='STARTED'
  {% endset %}
  {% do run_query(save) %}
 {% endif %}
 {% do run_query('drop table ' ~ mapped) %}
 {% do run_query('drop table ' ~ tmp) %}
{% endmacro %}

{% macro ev_csv_contract(src) %}
 {% if src=='VEHICLES' %}
  {{ return(['OBJECTID', 'ALTERNATIVE_MOTIVE_POWER', 'BASIC_COLOUR', 'BODY_TYPE', 'CC_RATING', 'CHASSIS7', 'CLASS', 'ENGINE_NUMBER', 'FIRST_NZ_REGISTRATION_YEAR', 'FIRST_NZ_REGISTRATION_MONTH', 'GROSS_VEHICLE_MASS', 'HEIGHT', 'IMPORT_STATUS', 'INDUSTRY_CLASS', 'INDUSTRY_MODEL_CODE', 'MAKE', 'MODEL', 'MOTIVE_POWER', 'MVMA_MODEL_CODE', 'NUMBER_OF_AXLES', 'NUMBER_OF_SEATS', 'NZ_ASSEMBLED', 'ORIGINAL_COUNTRY', 'POWER_RATING', 'PREVIOUS_COUNTRY', 'ROAD_TRANSPORT_CODE', 'SUBMODEL', 'TLA', 'POSTCODE', 'TRANSMISSION_TYPE', 'VDAM_WEIGHT', 'VEHICLE_TYPE', 'VEHICLE_USAGE', 'VEHICLE_YEAR', 'VIN11', 'WIDTH', 'SYNTHETIC_GREENHOUSE_GAS', 'FC_COMBINED', 'FC_URBAN', 'FC_EXTRA_URBAN']) }}
 {% else %}
  {{ return(['STATION_ID','OPERATOR_NAME','UPDATED_AT']) }}
 {% endif %}
{% endmacro %}

{% macro ev_csv_relation(db,table_name,trial) -%}
{{- db ~ ('.LANDING.EV20_' ~ (invocation_id|replace('-','')) ~ '_' if trial else '.AUDIT.') ~ table_name -}}
{%- endmacro %}

{# Exercise the actual CSV guard against the unchanged May file. Session-only audit targets. #}
{% macro ev_csv_audit_test() %}
{% if execute %}
 {% set db=target.database|upper %}
 {% if db!='NZ_EV_ANALYTICS_DEV' or target.role|upper!='EV_DBT_DEV' or target.schema|upper!='LANDING' %}
  {{ exceptions.raise_compiler_error('Select DEV LANDING as EV_DBT_DEV') }}
 {% endif %}
 {% set a=ev_csv_relation(db,'INGESTION_AUDIT',true)|trim %}
 {% set r=ev_csv_relation(db,'REJECTED_RECORDS',true)|trim %}
 {% set aid='TEST-' ~ invocation_id %}
 {% set file='vehicles_20260531.csv' %}
 {% set prefix=db ~ '.LANDING.EV20_' ~ (invocation_id|replace('-','')) ~ '_' %}
 {% if a!=prefix ~ 'INGESTION_AUDIT' or r!=prefix ~ 'REJECTED_RECORDS' %}
  {{ exceptions.raise_compiler_error('Unexpected test table names') }}
 {% endif %}
 {% do run_query('create temporary table ' ~ a ~ ' like ' ~ db ~ '.AUDIT.INGESTION_AUDIT') %}
 {% do run_query('create temporary table ' ~ r ~ ' like ' ~ db ~ '.AUDIT.REJECTED_RECORDS') %}
 {% set seed %}
 insert into {{ a }} (attempt_id,source_name,file_name,load_status)
 values ('{{ aid }}','VEHICLES','{{ file }}','STARTED')
 {% endset %}
 {% do run_query(seed) %}
 {% do ev_csv_guard(db,'VEHICLES',file,549665,aid,true) %}
 {% set verify %}
 with wanted as (
 select column1 as rn,column2 as oid from values
 (228429,'3295377'),(241441,'5601902'),(329496,'4610005'),(340356,'4259508')
 )
 select (select count(*) from {{ a }}), (select count(*) from {{ r }}),
 count(*),count(distinct w.rn)
 from {{ a }} a join {{ r }} r on r.run_id=a.csv_check:run_id::varchar
 join wanted w on r.file_row_number=w.rn and r.object_id=w.oid
 where a.attempt_id='{{ aid }}' and r.run_id='CSV-{{ aid }}'
 and a.csv_check:status::varchar='CHECKED' and a.csv_check:rows::int=549665
 and a.csv_check:rejects::int=4 and a.csv_check:expected_columns::int=40
 and r.file_key=a.csv_check:key::varchar and r.file_name='{{ file }}'
 and r.error_category='CSV_PARSING' and r.error_code='ESCAPED_DELIMITER'
 and r.source_name='VEHICLES' and r.rejected_at is not null and r.resolution_status='OPEN'
 and r.resolved_at is null and r.resolved_run_id is null
 and r.expected_columns=40 and r.observed_columns=39
 and r.error_description like 'Unquoted delimiter escaped after field 8.%'
 {% endset %}
 {% set result=run_query(verify).rows[0] %}
 {% do run_query('drop table ' ~ r) %}
 {% do run_query('drop table ' ~ a) %}
 {% if result|list != [1,4,4,4] %}
  {{ exceptions.raise_compiler_error('Expected [1,4,4,4] for attempts, rejects, matches, unique rows. Got ' ~ result|list) }}
 {% endif %}
 {{ log('CSV audit test PASS | 549665 rows | 4 ESCAPED_DELIMITER | 4 IDs matched | 4 OPEN with timestamps | temporary audit tables only',info=true) }}
{% endif %}
{% endmacro %}
