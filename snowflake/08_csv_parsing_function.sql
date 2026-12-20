-- =====================================================
-- 08. Custom CSV Parsing and Validation Function
-- Project: NZ EV Analytics
-- =====================================================

USE ROLE ACCOUNTADMIN;
USE DATABASE NZ_EV_ANALYTICS_DEV;
USE SCHEMA LANDING;


CREATE FUNCTION IF NOT EXISTS EV_CSV_LINE_V1(
    LINE_TEXT VARCHAR,
    IS_HEADER BOOLEAN
)
RETURNS VARIANT
LANGUAGE PYTHON
RUNTIME_VERSION = '3.11'
HANDLER = 'inspect_line'
AS
$$
import csv, re

token = re.compile(r'("(?:[^"]|"")*"|[^",]*)(,|$)')

def inspect_line(line_text, is_header):

    s = (line_text or '').removesuffix('\r')

    if not s or '\x00' in s or '\r' in s or '\n' in s:
        return {'error':'INVALID_RECORD_BOUNDARY'}

    pos, escaped = 0, []

    try:
        fields = next(csv.reader([s], strict=True))

        for i in range(len(fields)):
            m = token.match(s, pos)

            if not m or (m[2] == ',') != (i < len(fields)-1):
                return {'error':'MALFORMED_QUOTES'}

            field = m[1]

            if not field.startswith('"') and field.endswith('\\'):
                if not m[2] or field.endswith('\\\\') or s[m.end():].startswith('"'):
                    return {'error':'AMBIGUOUS_ESCAPE'}

                escaped.append(i+1)

            pos = m.end()

        if pos != len(s):
            return {'error':'MALFORMED_QUOTES'}

    except (csv.Error, StopIteration):
        return {'error':'CSV_SYNTAX'}

    result = {
        'width': len(fields),
        'parsed': len(fields)-len(escaped),
        'escaped': escaped,
        'id': fields[0] if fields else ''
    }

    if len(fields) >= 8:
        result['engine'] = fields[7]

    if is_header:
        result['names'] = [v.upper() for v in fields]

    return result
$$;


-- Grant function access to dbt execution role

GRANT USAGE
ON FUNCTION EV_CSV_LINE_V1(VARCHAR, BOOLEAN)
TO ROLE EV_DBT_DEV;


-- Verification

SHOW USER FUNCTIONS LIKE 'EV_CSV_LINE_V1'
IN SCHEMA LANDING;
