
WITH landed AS (

    SELECT
        attempt_id,
        file_name,
        file_key,
        COUNT(*) AS rows_landed,
        COUNT(DISTINCT file_row_number) AS row_numbers

    FROM {{ ref('raw_charging_stations') }}

    GROUP BY
        attempt_id,
        file_name,
        file_key

),

manifest AS (

    SELECT
        file_name,
        file_key,
        COUNT(*) AS matches,
        MAX(expected_rows) AS expected_rows

    FROM {{ target.database }}.CONFIG.FILE_MANIFEST

    WHERE source_name = 'CHARGING_STATIONS'

    GROUP BY
        file_name,
        file_key

),

audit AS (

    SELECT
        attempt_id,
        file_name,
        file_key,
        COUNT(*) AS matches,
        MAX(rows_loaded) AS rows_loaded

    FROM {{ target.database }}.AUDIT.INGESTION_AUDIT

    WHERE source_name = 'CHARGING_STATIONS'
      AND load_status = 'LOADED'

    GROUP BY
        attempt_id,
        file_name,
        file_key

)

SELECT
    l.*,
    m.expected_rows,
    a.rows_loaded AS audited_rows

FROM landed l

LEFT JOIN manifest m
    ON l.file_name = m.file_name
    AND l.file_key = m.file_key

LEFT JOIN audit a
    ON l.attempt_id = a.attempt_id
    AND l.file_name = a.file_name
    AND l.file_key = a.file_key

WHERE l.attempt_id IS NULL
   OR l.file_name IS NULL
   OR l.file_key IS NULL
   OR COALESCE(m.matches, 0) <> 1
   OR COALESCE(a.matches, 0) <> 1
   OR m.expected_rows IS NULL
   OR a.rows_loaded IS NULL
   OR l.rows_landed <> m.expected_rows
   OR l.rows_landed <> a.rows_loaded
   OR l.row_numbers <> l.rows_landed
