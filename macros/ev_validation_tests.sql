
{% macro ev_check_threshold() %}

    {% set cases %}

        WITH examples AS (

            SELECT
                column1 AS n,
                column2 AS good,
                column3 AS bad,
                column4 AS pct,
                column5 AS partial_ok,
                column6 AS critical,
                column7 AS wanted

            FROM VALUES
                (549665,549661,4,5,true,false,'PARTIAL_SUCCESS'),
                (100,95,5,5,true,false,'PARTIAL_SUCCESS'),
                (100,94,6,5,true,false,'BLOCKED'),
                (100,99,1,5,false,false,'BLOCKED'),
                (100,99,1,0,true,false,'BLOCKED'),
                (100,99,1,5,true,true,'BLOCKED'),
                (100,98,1,5,true,false,'BLOCKED'),
                (100,100,0,0,false,false,'PASSED'),
                (0,0,0,5,true,false,'BLOCKED')

        ),

        outcomes AS (

            SELECT
                *,
                {{ ev_status() }} AS actual

            FROM examples

        )

        SELECT *
        FROM outcomes
        WHERE actual <> wanted
           OR actual IS NULL

    {% endset %}

    {% if execute %}

        {% if run_query(cases).rows | length > 0 %}

            {{ exceptions.raise_compiler_error(
                'Threshold self-test failed'
            ) }}

        {% endif %}

        {{ log(
            '9 threshold cases passed',
            info=true
        ) }}

    {% endif %}

{% endmacro %}
