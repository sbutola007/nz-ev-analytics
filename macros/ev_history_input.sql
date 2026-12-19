
{% macro ev_history_input(
    feed,
    delivery,
    ingestion,
    quality,
    manifest,
    rejects,
    key_expression
) %}

    {# 1. Validate environment #}

    {% if feed not in ['VEHICLES', 'CHARGING_STATIONS']
        or target.database | upper != 'NZ_EV_ANALYTICS_DEV'
        or target.role | upper != 'EV_DBT_DEV'
        or target.schema | upper != 'LANDING'
        or flags.FULL_REFRESH %}

        {{ exceptions.raise_compiler_error(
            'Use DEV LANDING and a supported snapshot feed'
        ) }}

    {% endif %}


    {# 2. Identify approved file versions #}

    {% set approved %}

        SELECT
            a.attempt_id,
            a.file_key,
            a.file_name,
            a.started_at,
            m.snapshot_date,
            q.valid_rows,
            q.rejected_rows,
            a.rows_loaded,
            q.run_id

        FROM {{ ingestion }} a

        JOIN {{ quality }} q
            ON q.run_id = a.quality_run_id
           AND q.attempt_id = a.attempt_id
           AND q.source_name = a.source_name
           AND q.file_name = a.file_name
           AND q.file_key = a.file_key

        JOIN {{ manifest }} m
            ON m.source_name = a.source_name
           AND m.file_name = a.file_name
           AND m.file_key = a.file_key

        WHERE a.source_name = '{{ feed }}'
          AND a.load_status = 'LOADED'
          AND q.batch_status IN (
              'PASSED',
              'PARTIAL_SUCCESS'
          )
          AND q.valid_rows > 0
          AND q.rejected_rows >= 0
          AND q.valid_rows + q.rejected_rows = a.rows_loaded
          AND a.rows_loaded = q.observed_rows
          AND a.rows_loaded = m.expected_rows
          AND m.snapshot_date IS NOT NULL

    {% endset %}


    {# 3. Exclude rejected records #}

    {% set input_sql %}

        WITH approved AS (

            {{ approved }}

        ),

        valid_records AS (

            SELECT
                o.*,
                {{ key_expression }} AS entity_id,
                p.snapshot_date AS source_snapshot_date,
                p.started_at AS delivery_started_at

            FROM {{ delivery }} o

            JOIN approved p
                ON o.attempt_id = p.attempt_id
               AND o.file_name = p.file_name
               AND o.file_key = p.file_key

            WHERE NOT EXISTS (

                SELECT 1
                FROM {{ rejects }} x
                WHERE x.run_id = p.run_id
                  AND x.file_name = o.file_name
                  AND x.file_key = o.file_key
                  AND x.file_row_number = o.file_row_number

            )

        )

        {# 4. Select the latest approved record per entity #}

        SELECT * EXCLUDE (delivery_started_at)

        FROM valid_records

        WHERE entity_id IS NOT NULL

        QUALIFY ROW_NUMBER() OVER (

            PARTITION BY entity_id

            ORDER BY
                source_snapshot_date DESC,
                file_name DESC,
                delivery_started_at DESC,
                attempt_id DESC,
                file_row_number DESC

        ) = 1

    {% endset %}


    {# 5. Validate snapshot input before writing ODS #}

    {% if execute %}

        {% set guard %}

            WITH approved AS (

                {{ approved }}

            ),

            input_rows AS (

                {{ input_sql }}

            )

            SELECT
                (SELECT COUNT(*) FROM approved),
                (SELECT COUNT(*) FROM input_rows),
                (SELECT COUNT(DISTINCT entity_id)
                 FROM input_rows),
                (
                    SELECT COUNT(*)
                    FROM (
                        SELECT attempt_id
                        FROM approved
                        GROUP BY attempt_id
                        HAVING COUNT(*) <> 1
                    )
                )

        {% endset %}

        {% set result = run_query(guard).rows[0] %}

        {% if result[0] <= 0
            or result[1] <= 0
            or result[1] != result[2]
            or result[3] != 0 %}

            {{ exceptions.raise_compiler_error(
                'Snapshot input validation failed for '
                ~ feed ~ ': ' ~ result
            ) }}

        {% endif %}

        {{ log(
            'Snapshot input PASS: ' ~ feed
            ~ ' | Approved deliveries: ' ~ result[0]
            ~ ' | Unique entities: ' ~ result[1],
            info=true
        ) }}

    {% endif %}

    {{ input_sql }}

{% endmacro %}
