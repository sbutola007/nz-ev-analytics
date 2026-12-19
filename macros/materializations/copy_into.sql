
{% materialization copy_into, adapter='snowflake' %}

    {# 1. Validate environment and destination #}

    {% set env = target.name | upper %}
    {% set db = target.database | upper %}
    {% set src = config.get('meta', {}).get('feed') %}
    {% if src not in ['VEHICLES', 'CHARGING_STATIONS', 'TERRITORIAL_AUTHORITY'] %}
        {{ exceptions.raise_compiler_error('Missing or unsupported meta.feed') }}
    {% endif %}


    {% if env != 'DEV'
        or db != 'NZ_EV_ANALYTICS_DEV'
        or (target.role | upper) != 'EV_DBT_DEV'
        or (this.database | upper) != db
        or (this.schema | upper) != 'LANDING'
        or (this.identifier | upper) != ('RAW_' ~ src) %}

        {{ exceptions.raise_compiler_error(
            'Check target, database, role and LANDING destination'
        ) }}

    {% endif %}

    {% if flags.FULL_REFRESH
        or src not in ['VEHICLES', 'CHARGING_STATIONS', 'TERRITORIAL_AUTHORITY'] %}

        {{ exceptions.raise_compiler_error(
            'Full refresh is disabled or unsupported feed: ' ~ src
        ) }}

    {% endif %}

    {% set dest = adapter.get_relation(
        database=this.database,
        schema=this.schema,
        identifier=this.identifier
    ) %}

    {% if dest is none or not dest.is_table %}

        {{ exceptions.raise_compiler_error(
            'Missing physical landing table: ' ~ this
        ) }}

    {% endif %}


    {# 2. Read active ingestion configuration #}

    {% set cfg_sql %}

        SELECT filename_regex, stage_name, format_name
        FROM {{ db }}.CONFIG.INGESTION_CONFIG
        WHERE source_name = '{{ src }}'
          AND is_active
          AND target_table = '{{ this.identifier | upper }}'

    {% endset %}

    {% set cfg = run_query(cfg_sql) %}

    {% if cfg.rows | length != 1 %}

        {{ exceptions.raise_compiler_error(
            'Expected one active feed configuration for ' ~ src
        ) }}

    {% endif %}

    {% set pattern = cfg.rows[0][0] %}
    {% set stage_name = cfg.rows[0][1] %}
    {% set feed_format = cfg.rows[0][2] %}
    {% for identifier in [stage_name, feed_format] %}
        {% if not identifier or not modules.re.fullmatch('[A-Z_][A-Z0-9_]*', identifier) %}
            {{ exceptions.raise_compiler_error('Invalid configured stage or format') }}
        {% endif %}
    {% endfor %}
    {% set stage = db ~ '.LANDING.' ~ stage_name %}
    {% set format = db ~ '.LANDING.' ~ feed_format %}


    {# 3. Automatically discover files in S3 #}

    {% set listed = run_query(
        'LIST @' ~ stage
    ) %}

    {% set files = [] %}

    {% for row in listed.rows %}

        {% set path = row[0] | string %}
        {% set file = path.split('/')[-1] %}

        {% if modules.re.fullmatch(pattern, file) %}

            {% if not modules.re.fullmatch(
                '[a-z_]+[0-9]{8}(_[0-9]{6})?[.](csv|json)',
                file
            )
                or not path.endswith('/sources/' ~ file)
                or file in files %}

                {{ exceptions.raise_compiler_error(
                    'Unexpected or duplicate stage path: ' ~ path
                ) }}

            {% endif %}

            {% do files.append(file) %}

        {% endif %}

    {% endfor %}

    {{ log(
        src ~ ' | Discovered files: ' ~ (files | length),
        info=true
    ) }}


    {# 4. Recover unfinished deliveries before discovering new versions #}

    {% set pending_sql %}
        SELECT attempt_id, load_status, file_name, file_key, rows_loaded
        FROM {{ db }}.AUDIT.INGESTION_AUDIT
        WHERE source_name = '{{ src }}'
          AND load_status IN ('STARTED','BLOCKED','LOADED')
          AND ods_processed_at IS NULL
    {% endset %}
    {% set pending = run_query(pending_sql).rows %}
    {% set deliveries = [] %}

    {% if pending | length > 0 %}
        {% if pending | length != 1 or pending[0][1] != 'LOADED' %}
            {{ exceptions.raise_compiler_error('Unresolved ingestion requires review: ' ~ src) }}
        {% endif %}
        {% set recovery_sql %}
            SELECT COUNT(*), COUNT(DISTINCT file_row_number)
            FROM {{ this }} r
            JOIN {{ db }}.AUDIT.INGESTION_AUDIT a
              ON r.attempt_id = a.attempt_id
             AND r.file_name = a.file_name AND r.file_key = a.file_key
            WHERE a.source_name = '{{ src }}'
              AND a.load_status = 'LOADED' AND a.ods_processed_at IS NULL
        {% endset %}
        {% set recovered = run_query(recovery_sql).rows[0] %}
        {% if recovered[0] <= 0 or recovered[0] != pending[0][4] or recovered[1] != recovered[0] %}
            {{ exceptions.raise_compiler_error('Pending LANDING batch does not reconcile: ' ~ src) }}
        {% endif %}
        {{ log(src ~ ' | Pending batch retained for recovery', info=true) }}
    {% else %}
        {% for file in files | sort %}
            {% set delivery = ev_register_files(db, src, file, feed_format, stage_name) %}
            {% if delivery.expected is none or delivery.expected <= 0 %}
                {{ exceptions.raise_compiler_error('Invalid manifest row count: ' ~ file) }}
            {% endif %}
            {% set done_sql %}
                SELECT COUNT(*) FROM {{ db }}.AUDIT.INGESTION_AUDIT
                WHERE source_name = '{{ src }}' AND file_name = '{{ delivery.file }}'
                  AND file_key = '{{ delivery.key }}' AND load_status = 'LOADED'
                  AND ods_processed_at IS NOT NULL
            {% endset %}
            {% if run_query(done_sql).rows[0][0] == 0 %}
                {% set stamp = modules.re.search('[0-9]{8}', file).group() %}
                {% set older_sql %}
                    SELECT COUNT(*) FROM {{ db }}.AUDIT.INGESTION_AUDIT
                    WHERE source_name = '{{ src }}' AND load_status = 'LOADED'
                      AND ods_processed_at IS NOT NULL
                      AND (delivery_date > TO_DATE('{{ stamp }}','YYYYMMDD')
                        OR (delivery_date = TO_DATE('{{ stamp }}','YYYYMMDD')
                            AND file_name > '{{ file }}'))
                {% endset %}
                {% if run_query(older_sql).rows[0][0] > 0 %}
                    {{ exceptions.raise_compiler_error('Older delivery requires review: ' ~ file) }}
                {% endif %}
                {% do deliveries.append(delivery) %}
            {% endif %}
        {% endfor %}
        {% if deliveries | length > 1 %}
            {{ exceptions.raise_compiler_error('Multiple new deliveries require ordered replay: ' ~ src) }}
        {% endif %}
        {% if deliveries | length == 1 %}
            {% do run_query('TRUNCATE TABLE ' ~ this) %}
        {% endif %}
    {% endif %}

    {# 5. Process each discovered file version #}

    {% for delivery in deliveries %}

        {% set file = delivery.file %}
        {% set expected = delivery.expected %}
        {% set key = delivery.key %}
        {% set attempt = invocation_id ~ '-' ~ src ~ '-' ~ file %}


            {# 6. Record ingestion start #}

            {% set start_log %}

                INSERT INTO {{ db }}.AUDIT.INGESTION_AUDIT
                (
                    attempt_id,
                    source_name,
                    file_name,
                    file_key,
                    load_status,
                    delivery_date
                )
                VALUES
                (
                    '{{ attempt }}',
                    '{{ src }}',
                    '{{ file }}',
                    '{{ key }}',
                    'STARTED',
                    TO_DATE('{{ modules.re.search('[0-9]{8}', file).group() }}','YYYYMMDD')
                )

            {% endset %}

            {% do run_query(start_log) %}


            {# 7. Validate CSV structure before COPY #}

            {% if src == 'VEHICLES' %}

                {% do ev_csv_guard(
                    db,
                    src,
                    file,
                    expected,
                    attempt,
                    stage_name=stage_name,
                    feed_format=feed_format
                ) %}

                {% set guard_key_sql %}

                    SELECT csv_check:key::string
                    FROM {{ db }}.AUDIT.INGESTION_AUDIT
                    WHERE attempt_id = '{{ attempt }}'

                {% endset %}

                {% set guard_key = run_query(guard_key_sql).rows %}

                {% if guard_key | length != 1
                    or guard_key[0][0] != key %}

                    {% do ev_csv_stop(
                        db,
                        attempt,
                        'FILE_CHANGED_BEFORE_COPY'
                    ) %}

                {% endif %}

            {% endif %}


            {# 8. Load the new file version into RAW #}

            {% call statement(
                'copy_' ~ loop.index,
                auto_begin=false
            ) %}

                {{ sql
                    | replace('__EV_STAGE__', stage)
                    | replace('__EV_FORMAT__', format)
                    | replace('__EV_FILE__', file)
                    | replace('__EV_ATTEMPT__', attempt)
                }}

            {% endcall %}


            {# 9. Reconcile the current ingestion attempt #}

            {% set reconcile %}

                SELECT
                    COUNT(*),
                    COUNT(DISTINCT file_row_number),
                    COUNT(DISTINCT file_key),
                    MIN(file_key),
                    COUNT(file_key)

                    {% if src == 'VEHICLES' %}
                    ,
                    (
                        SELECT MAX(csv_check:key::string)
                        FROM {{ db }}.AUDIT.INGESTION_AUDIT
                        WHERE attempt_id = '{{ attempt }}'
                    )
                    {% endif %}

                FROM {{ this }}
                WHERE attempt_id = '{{ attempt }}'
                  AND file_name = '{{ file }}'

            {% endset %}

            {% set counts = run_query(reconcile).rows[0] %}

            {% set ok = (
                counts[0] == expected
                and counts[1] == expected
                and counts[2] == 1
                and counts[3] == key
                and counts[4] == expected
                and (
                    src != 'VEHICLES'
                    or counts[5] == key
                )
            ) %}


            {# 10. Record ingestion result #}

            {% set finish_log %}

                UPDATE {{ db }}.AUDIT.INGESTION_AUDIT

                SET finished_at = CURRENT_TIMESTAMP(),
                    rows_loaded = {{ counts[0] }},
                    file_key = '{{ key }}',
                    load_status = '{{ "LOADED" if ok else "BLOCKED" }}'

                WHERE attempt_id = '{{ attempt }}'
                  AND source_name = '{{ src }}'

            {% endset %}

            {% do run_query(finish_log) %}


            {% if not ok %}

                {{ exceptions.raise_compiler_error(
                    'Reconciliation failed for ' ~ file
                    ~ '. Check AUDIT.INGESTION_AUDIT.'
                ) }}

            {% endif %}

            {{ log(
                file ~ ' | Landed rows: ' ~ counts[0]
                ~ ' | Quality approval pending',
                info=true
            ) }}

    {% endfor %}


    {# 11. Return the existing physical RAW table #}

    {% call statement('main', auto_begin=false) %}

        SELECT {{ deliveries | length }} AS matched_files

    {% endcall %}

    {{ return({'relations': [dest]}) }}

{% endmaterialization %}
