
{% materialization copy_into, adapter='snowflake' %}

    {# 1. Validate environment and destination #}

    {% set env = target.name | upper %}
    {% set db = target.database | upper %}
    {% set src = config.require('feed') %}
    {% set feed_format = config.require('feed_format') %}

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
        or src not in ['VEHICLES', 'CHARGING_STATIONS'] %}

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

        SELECT filename_regex
        FROM {{ db }}.CONFIG.INGESTION_CONFIG
        WHERE source_name = '{{ src }}'
          AND is_active
          AND target_table = '{{ this.identifier | upper }}'
          AND stage_name = 'EV_SOURCES'
          AND format_name = '{{ feed_format }}'

    {% endset %}

    {% set cfg = run_query(cfg_sql) %}

    {% if cfg.rows | length != 1 %}

        {{ exceptions.raise_compiler_error(
            'Expected one active feed configuration for ' ~ src
        ) }}

    {% endif %}

    {% set pattern = cfg.rows[0][0] %}


    {# 3. Automatically discover files in S3 #}

    {% set listed = run_query(
        'LIST @' ~ db ~ '.LANDING.EV_SOURCES'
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


    {# 4. Register new file versions automatically #}

    {% set deliveries = [] %}

    {% for file in files | sort %}

        {% set delivery = ev_register_files(
            db,
            src,
            file,
            feed_format
        ) %}

        {% if delivery.expected is none
            or delivery.expected <= 0 %}

            {{ exceptions.raise_compiler_error(
                'Invalid manifest row count for ' ~ file
            ) }}

        {% endif %}

        {% do deliveries.append(delivery) %}

    {% endfor %}


    {# 5. Process each discovered file version #}

    {% for delivery in deliveries %}

        {% set file = delivery.file %}
        {% set expected = delivery.expected %}
        {% set key = delivery.key %}
        {% set attempt = invocation_id ~ '-' ~ src ~ '-' ~ file %}


        {# Check whether this exact version already exists in RAW #}

        {% set prior_sql %}

            SELECT
                COUNT(*),
                COUNT(DISTINCT r.file_row_number),
                COUNT(DISTINCT r.attempt_id),
                COUNT(DISTINCT r.file_key),
                COUNT(a.attempt_id)

            FROM {{ this }} r

            LEFT JOIN {{ db }}.AUDIT.INGESTION_AUDIT a
                ON a.attempt_id = r.attempt_id
               AND a.file_key = r.file_key
               AND a.file_name = r.file_name
               AND a.source_name = '{{ src }}'
               AND a.load_status = 'LOADED'
               AND a.rows_loaded = {{ expected }}

            WHERE r.file_name = '{{ file }}'
              AND r.file_key = '{{ key }}'

        {% endset %}

        {% set prior = run_query(prior_sql).rows[0] %}


        {% if prior[0] > 0 %}

            {# Existing version must reconcile before skipping #}

            {% if prior[0] != expected
                or prior[1] != expected
                or prior[2] != 1
                or prior[3] != 1
                or prior[4] != expected %}

                {{ exceptions.raise_compiler_error(
                    'Previously landed version needs review: ' ~ file
                ) }}

            {% endif %}

            {{ log(
                'Already landed. Skipping unchanged file: ' ~ file,
                info=true
            ) }}


        {% else %}

            {# Check for unresolved attempts for this version #}

            {% set unresolved_sql %}

                SELECT COUNT(*)
                FROM {{ db }}.AUDIT.INGESTION_AUDIT
                WHERE source_name = '{{ src }}'
                  AND file_name = '{{ file }}'
                  AND (
                      file_key = '{{ key }}'
                      OR file_key IS NULL
                  )
                  AND load_status IN (
                      'STARTED',
                      'BLOCKED',
                      'LOADED'
                  )

            {% endset %}

            {% set unresolved = run_query(unresolved_sql) %}

            {% if unresolved.rows[0][0] > 0 %}

                {{ exceptions.raise_compiler_error(
                    'Existing ingestion attempt requires review: '
                    ~ file
                ) }}

            {% endif %}


            {# 6. Record ingestion start #}

            {% set start_log %}

                INSERT INTO {{ db }}.AUDIT.INGESTION_AUDIT
                (
                    attempt_id,
                    source_name,
                    file_name,
                    file_key,
                    load_status
                )
                VALUES
                (
                    '{{ attempt }}',
                    '{{ src }}',
                    '{{ file }}',
                    '{{ key }}',
                    'STARTED'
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
                    attempt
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

        {% endif %}

    {% endfor %}


    {# 11. Return the existing physical RAW table #}

    {% call statement('main', auto_begin=false) %}

        SELECT {{ deliveries | length }} AS matched_files

    {% endcall %}

    {{ return({'relations': [dest]}) }}

{% endmaterialization %}
