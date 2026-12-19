
WITH dates AS (

    SELECT
        DATEADD(
            DAY,
            ROW_NUMBER() OVER (ORDER BY SEQ4()) - 1,
            '1900-01-01'::DATE
        ) AS calendar_date

    FROM TABLE(GENERATOR(ROWCOUNT => 73414))

)

SELECT
    TO_NUMBER(
        TO_CHAR(calendar_date, 'YYYYMMDD')
    ) AS date_key,

    calendar_date,
    YEAR(calendar_date) AS calendar_year,
    QUARTER(calendar_date) AS calendar_quarter,
    MONTH(calendar_date) AS month_number,
    MONTHNAME(calendar_date) AS month_name,
    DAY(calendar_date) AS day_of_month,
    DAYNAME(calendar_date) AS day_name,
    CURRENT_TIMESTAMP() AS refreshed_at

FROM dates
