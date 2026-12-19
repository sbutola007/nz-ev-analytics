
{% macro ev_register_files(db, src, file, feed_format) %}

    {% set vehicle = src == 'VEHICLES' %}

    {% if src not in ['VEHICLES', 'CHARGING_STATIONS'] %}
        {{ exceptions.raise_compiler_error(
            'Unsupported feed: ' ~ src
        ) }}
    {% endif %}

    {# Read the existing Snowflake content key #}

    {% set key_sql %}
        SELECT DISTINCT METADATA$FILE_CONTENT_KEY
        FROM @{{ db }}.LANDING.EV_SOURCES/{{ file }}
        (FILE_FORMAT => '{{ db }}.LANDING.{{ feed_format }}') t
        WHERE SPLIT_PART(METADATA$FILENAME, '/', -1)
              = '{{ file }}'
    {% endset %}

    {% set keys = run_query(key_sql).rows %}

    {% if keys | length != 1 or not keys[0][0] %}
        {{ exceptions.raise_compiler_error(
            'Empty or ambiguous file: ' ~ file
        ) }}
    {% endif %}

    {% set key = keys[0][0] | string | replace("'", "''") %}

    {# Check whether this exact version is registered #}

    {% set existing_sql %}
        SELECT expected_rows
        FROM {{ db }}.CONFIG.FILE_MANIFEST
        WHERE source_name = '{{ src }}'
          AND file_name = '{{ file }}'
          AND file_key = '{{ key }}'
    {% endset %}

    {% set existing = run_query(existing_sql).rows %}

    {% if existing | length > 1 %}
        {{ exceptions.raise_compiler_error(
            'Duplicate manifest version: ' ~ file
        ) }}
    {% endif %}

    {% if existing | length == 1 %}

        {{ return({
            'file': file,
            'key': key,
            'expected': existing[0][0]
        }) }}

    {% endif %}

    {# Profile only new file versions #}

    {% set counts_sql %}
        SELECT
            COUNT(*),
            COUNT(DISTINCT
                {% if vehicle %}
                    NULLIF(TRIM(t.$1::VARCHAR), '')
                {% else %}
                    NULLIF(TRIM(COALESCE(
                        t.$1:OBJECTID::VARCHAR,
                        t.$1:attributes:OBJECTID::VARCHAR,
                        t.$1:properties:OBJECTID::VARCHAR
                    )), '')
                {% endif %}
            ),
            {% if vehicle %}
                COUNT(CASE WHEN UPPER(TRIM(t.$18::VARCHAR))
                    IN ('ELECTRIC', 'PLUGIN PETROL HYBRID')
                    THEN 1 END)
            {% else %}
                NULL::NUMBER
            {% endif %},
            COUNT(DISTINCT METADATA$FILE_CONTENT_KEY),
            MIN(METADATA$FILE_CONTENT_KEY)
        FROM @{{ db }}.LANDING.EV_SOURCES/{{ file }}
        (FILE_FORMAT => '{{ db }}.LANDING.{{ feed_format }}') t
        WHERE SPLIT_PART(METADATA$FILENAME, '/', -1)
              = '{{ file }}'
    {% endset %}

    {% set counts = run_query(counts_sql).rows[0] %}

    {% if counts[0] <= 0
        or counts[3] != 1
        or counts[4] != keys[0][0] %}

        {{ exceptions.raise_compiler_error(
            'Empty file or content changed during profiling: ' ~ file
        ) }}

    {% endif %}

    {% set stamp = modules.re.search('[0-9]{8}', file).group() %}

    {% set insert_sql %}
        INSERT INTO {{ db }}.CONFIG.FILE_MANIFEST
        (
            source_name,
            file_name,
            file_key,
            snapshot_date,
            expected_rows,
            expected_distinct_ids,
            expected_plugins,
            evidence_source
        )
        SELECT
            '{{ src }}',
            '{{ file }}',
            '{{ key }}',
            TO_DATE('{{ stamp }}', 'YYYYMMDD'),
            {{ counts[0] }},
            {{ counts[1] }},
            {{ counts[2] if vehicle else 'NULL' }},
            'AUTO_STAGE_PROFILE'
        WHERE NOT EXISTS (
            SELECT 1
            FROM {{ db }}.CONFIG.FILE_MANIFEST
            WHERE source_name = '{{ src }}'
              AND file_name = '{{ file }}'
              AND file_key = '{{ key }}'
        )
    {% endset %}

    {% do run_query(insert_sql) %}

    {{ log(
        'Registered file version: ' ~ file
        ~ ' | Rows: ' ~ counts[0],
        info=true
    ) }}

    {{ return({
        'file': file,
        'key': key,
        'expected': counts[0]
    }) }}

{% endmacro %}
