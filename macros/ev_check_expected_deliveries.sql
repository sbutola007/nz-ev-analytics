{% macro ev_check_expected_deliveries() %}

    {% if execute %}

        {% set db = target.database | upper %}

        {% if db != 'NZ_EV_ANALYTICS_DEV'
            or target.role | upper != 'EV_DBT_DEV' %}

            {{ exceptions.raise_compiler_error(
                'Use DEV environment'
            ) }}

        {% endif %}


        {# 1. Identify daily feeds past their delivery deadline #}

        {% set config_sql %}

            SELECT
                source_name,
                filename_regex,
                stage_name,
                TO_CHAR(
                    CONVERT_TIMEZONE(
                        'Pacific/Auckland',
                        CURRENT_TIMESTAMP()
                    ),
                    'YYYYMMDD'
                ) AS delivery_stamp

            FROM {{ db }}.CONFIG.INGESTION_CONFIG

            WHERE is_active
              AND delivery_frequency = 'DAILY'
              AND TO_TIME(
                    CONVERT_TIMEZONE(
                        'Pacific/Auckland',
                        CURRENT_TIMESTAMP()
                    )
                  ) >= expected_by_time

        {% endset %}

        {% set feeds = run_query(config_sql).rows %}
        {% set missing = [] %}


        {# 2. Check expected source files #}

        {% for row in feeds %}

            {% set feed = row[0] %}
            {% set pattern = row[1] %}
            {% set stage = row[2] %}
            {% set stamp = row[3] %}
            {% set found = [] %}

            {% if feed not in [
                'VEHICLES',
                'CHARGING_STATIONS',
                'TERRITORIAL_AUTHORITY'
            ] or not modules.re.fullmatch(
                '[A-Z_][A-Z0-9_]*', stage
            ) %}

                {{ exceptions.raise_compiler_error(
                    'Invalid feed configuration'
                ) }}

            {% endif %}

            {% set files = run_query(
                'LIST @' ~ db ~ '.LANDING.' ~ stage
            ) %}

            {% for item in files.rows %}

                {% set path = item[0] | string %}
                {% set file = path.split('/')[-1] %}

                {% if modules.re.fullmatch(pattern, file)
                    and path.endswith('/sources/' ~ file) %}

                    {% set file_date = modules.re.search(
                        '[0-9]{8}', file
                    ) %}

                    {% if file_date
                        and file_date.group() == stamp %}

                        {% do found.append(file) %}

                    {% endif %}

                {% endif %}

            {% endfor %}


            {# 3. Audit missing deliveries without duplicates #}

            {% if found | length == 0 %}

                {% set audit_sql %}

                    INSERT INTO
                        {{ db }}.AUDIT.INGESTION_AUDIT
                    (
                        attempt_id,
                        source_name,
                        file_name,
                        delivery_date,
                        started_at,
                        finished_at,
                        load_status,
                        error_message
                    )

                    SELECT
                        '{{ invocation_id }}-{{ feed }}-missing',
                        '{{ feed }}',
                        'EXPECTED_{{ feed }}_{{ stamp }}',
                        TO_DATE('{{ stamp }}', 'YYYYMMDD'),
                        CURRENT_TIMESTAMP(),
                        CURRENT_TIMESTAMP(),
                        'MISSING_FILE',
                        'Expected daily file not received'

                    WHERE NOT EXISTS (

                        SELECT 1

                        FROM {{ db }}.AUDIT.INGESTION_AUDIT

                        WHERE source_name = '{{ feed }}'
                          AND delivery_date = TO_DATE(
                              '{{ stamp }}', 'YYYYMMDD'
                          )
                          AND load_status = 'MISSING_FILE'

                    )

                {% endset %}

                {% do run_query(audit_sql) %}
                {% do missing.append(feed) %}

                {{ log(
                    feed ~ ' | Expected daily file missing',
                    info=true
                ) }}

            {% else %}

                {{ log(
                    feed ~ ' | Expected file received',
                    info=true
                ) }}

            {% endif %}

        {% endfor %}


        {# 4. Fail the job if an expected delivery is missing #}

        {% if missing | length > 0 %}

            {{ exceptions.raise_compiler_error(
                'MISSING_FILE: ' ~ missing | join(', ')
            ) }}

        {% endif %}

        {{ log(
            'Expected delivery check PASS | Daily feeds checked: '
            ~ feeds | length,
            info=true
        ) }}

    {% endif %}

{% endmacro %}