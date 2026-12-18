{% materialization copy_into, adapter='snowflake' %}
  {# The connection already selects LANDING. Never create or replace a RAW table. #}
  {% set env = target.name | upper %}
  {% set db = target.database | upper %}
  {% set src = config.require('feed') %}
  {% set selected = config.get('delivery_file', '') %}
  {% if env not in ['DEV','UAT','PROD'] or db != ('NZ_EV_ANALYTICS_' ~ env)
        or (target.role | upper) != ('EV_DBT_' ~ env)
        or (this.database | upper) != db or (this.schema | upper) != 'LANDING'
        or (this.identifier | upper) != ('RAW_' ~ src) %}
    {{ exceptions.raise_compiler_error('Check target, database, role and LANDING.RAW_* destination') }}
  {% endif %}
  {% if flags.FULL_REFRESH or not modules.re.fullmatch('[A-Z_]+', src) %}
    {{ exceptions.raise_compiler_error('Full refresh is disabled; invalid feed is not allowed.') }}
  {% endif %}
  {% set dest = adapter.get_relation(database=this.database, schema=this.schema, identifier=this.identifier) %}
  {% if dest is none or not dest.is_table %}
    {{ exceptions.raise_compiler_error('Missing physical landing table. Check the setup and grants for ' ~ this) }}
  {% endif %}

  {% set cfg_sql %}
    select filename_regex from {{ db }}.CONFIG.INGESTION_CONFIG
    where source_name='{{ src }}' and is_active
      and target_table='{{ this.identifier | upper }}' and stage_name='EV_SOURCES'
      and format_name='{{ config.require("feed_format") }}'
  {% endset %}
  {% set cfg = run_query(cfg_sql) %}
  {% if cfg.rows | length != 1 %}
    {{ exceptions.raise_compiler_error('Need exactly one active feed configuration for ' ~ src) }}
  {% endif %}
  {% set pattern = cfg.rows[0][0] %}
  {% set listed = run_query('list @' ~ db ~ '.LANDING.EV_SOURCES') %}
  {% set files = [] %}
  {% for row in listed.rows %}
    {% set path = row[0] | string %}
    {% set file = path.split('/')[-1] %}
    {% if modules.re.fullmatch(pattern, file) and (not selected or selected == file) %}
      {% if not modules.re.fullmatch('[a-z_]+[0-9][0-9_-]*[.](csv|json)', file) or not path.endswith('/sources/' ~ file) or file in files %}
        {{ exceptions.raise_compiler_error('Unexpected or duplicate stage path: ' ~ path) }}
      {% endif %}
      {% do files.append(file) %}
    {% endif %}
  {% endfor %}
  {% if selected and selected not in files %}
    {{ exceptions.raise_compiler_error('Requested file not found: ' ~ selected) }}
  {% endif %}
  {# Preflight every discovered file before writing any rows. #}
  {% set deliveries = [] %}
  {% for file in files | sort %}
  {% set controls %}
    select m.expected_rows
    from {{ db }}.CONFIG.FILE_MANIFEST m
    join {{ db }}.CONFIG.INGESTION_CONFIG c on c.source_name=m.source_name
    where m.source_name='{{ src }}' and m.file_name='{{ file }}'
      and c.is_active and c.target_table='{{ this.identifier | upper }}'
      and c.stage_name='EV_SOURCES' and c.format_name='{{ config.require("feed_format") }}'
      and regexp_like(m.file_name,c.filename_regex)
  {% endset %}
  {% set check = run_query(controls) %}
  {% if check.rows | length != 1 or check.rows[0][0] <= 0 %}
    {{ exceptions.raise_compiler_error('Need one active configuration and a nonempty manifest for ' ~ file) }}
  {% endif %}
  {% do deliveries.append({'file': file, 'expected': check.rows[0][0]}) %}
  {% endfor %}
  {% for delivery in deliveries %}
  {% set file = delivery.file %}
  {% set expected = delivery.expected %}
  {% set attempt = invocation_id ~ '-' ~ src ~ '-' ~ file %}
  {# Serialize runs. Never reuse a filename for different contents. #}
  {% set prior_sql %}
    select count(*), count(distinct r.file_row_number), count(distinct r.attempt_id),
           count(distinct r.file_key), count(a.attempt_id)
    from {{ this }} r left join {{ db }}.AUDIT.INGESTION_AUDIT a
      on a.attempt_id=r.attempt_id and a.file_key=r.file_key and a.file_name=r.file_name
      and a.source_name='{{ src }}' and a.load_status='LOADED' and a.rows_loaded={{ expected }}
    where r.file_name='{{ file }}'
  {% endset %}
  {% set prior = run_query(prior_sql).rows[0] %}
  {% if prior[0] > 0 %}
    {% if prior[0] != expected or prior[1] != expected or prior[2] != 1 or prior[3] != 1 or prior[4] != expected %}
      {{ exceptions.raise_compiler_error('Previously landed rows need review. Check the ingestion audit.') }}
    {% endif %}
    {{ log('Already landed. Skipping ' ~ file ~ '. Quality approval is separate.', info=true) }}
  {% else %}
  {% set unresolved = run_query("select count(*) from " ~ db ~ ".AUDIT.INGESTION_AUDIT where source_name='" ~ src ~ "' and file_name='" ~ file ~ "' and load_status in ('STARTED','BLOCKED','LOADED')") %}
  {% if unresolved.rows[0][0] > 0 %}
    {{ exceptions.raise_compiler_error('Existing audit requires review for ' ~ file) }}
  {% endif %}
  {% set start_log %}
    insert into {{ db }}.AUDIT.INGESTION_AUDIT (attempt_id, source_name, file_name, load_status)
    values ('{{ attempt }}','{{ src }}','{{ file }}','STARTED')
  {% endset %}
  {% do run_query(start_log) %}

  {% if src in ['VEHICLES','STATION_OPERATORS'] %}
    {% do ev_csv_guard(db,src,file,expected,attempt) %}
  {% endif %}
  {% call statement('copy_' ~ loop.index, auto_begin=false) %}
    {{ sql | replace('__EV_FILE__', file) | replace('__EV_ATTEMPT__', attempt) }}
  {% endcall %}

  {# Verify this attempt independently. Only a separate quality check may approve it. #}
  {% set reconcile %}
    select count(*), count(distinct file_row_number), count(distinct file_key)
    {% if src in ['VEHICLES','STATION_OPERATORS'] %},
     (select max(csv_check:key::string) from {{ db }}.AUDIT.INGESTION_AUDIT where attempt_id='{{ attempt }}'), min(file_key)
    {% endif %}
    from {{ this }} where attempt_id='{{ attempt }}' and file_name='{{ file }}'
  {% endset %}
  {% set counts = run_query(reconcile).rows[0] %}
  {% set ok = counts[0] == expected and counts[1] == expected and counts[2] == 1 and (src not in ['VEHICLES','STATION_OPERATORS'] or (counts[3] and counts[3]==counts[4])) %}
  {% set finish_log %}
    update {{ db }}.AUDIT.INGESTION_AUDIT
    set finished_at=current_timestamp(), rows_loaded={{ counts[0] }},
        file_key=(select min(file_key) from {{ this }} where attempt_id='{{ attempt }}'),
        load_status='{{ "LOADED" if ok else "BLOCKED" }}'
    where attempt_id='{{ attempt }}' and source_name='{{ src }}'
  {% endset %}
  {% do run_query(finish_log) %}
  {% if not ok %}
    {{ exceptions.raise_compiler_error('Reconciliation failed for ' ~ file ~ '. See AUDIT.INGESTION_AUDIT.') }}
  {% endif %}
  {{ log(file ~ ' landed ' ~ counts[0] ~ ' rows. Quality approval pending.', info=true) }}
  {% endif %}
  {% endfor %}
  {% call statement('main', auto_begin=false) %}
    select {{ deliveries | length }} as matched_files
  {% endcall %}
  {{ return({'relations': [dest]}) }}
{% endmaterialization %}
