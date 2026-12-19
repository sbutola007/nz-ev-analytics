
WITH landed AS (

    SELECT
        file_name,
        file_key,
        COUNT(*) AS rows_landed,
        COUNT(DISTINCT file_row_number) AS row_numbers,
        COUNT(DISTINCT attempt_id) AS attempts

    FROM {{ ref('raw_charging_stations') }}

    GROUP BY file_name, file_key

),

manifest AS (

    SELECT
        file_name,
        file_key,
        COUNT(*) AS matches,
        MAX(expected_rows) AS expected

    FROM {{ target.database }}.CONFIG.FILE_MANIFEST

    WHERE source_name = 'CHARGING_STATIONS'

    GROUP BY file_name, file_key

)

SELECT
    l.*,
    m.matches,
    m.expected

FROM landed l

LEFT JOIN manifest m
    ON l.file_name = m.file_name
   AND l.file_key = m.file_key

WHERE l.file_key IS NULL
   OR COALESCE(m.matches, 0) <> 1
   OR m.expected IS NULL
   OR l.rows_landed <> m.expected
   OR l.row_numbers <> m.expected
   OR l.attempts <> 1
