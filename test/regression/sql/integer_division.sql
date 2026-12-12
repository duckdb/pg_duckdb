-- Postgres divides two integers with an integer division that truncates
-- towards zero. DuckDB only does that with its // operator, its / operator
-- always does a floating point division.
CREATE TABLE integer_division (id int, a int, b int, s smallint, l bigint, n numeric(10, 2), f float8);
INSERT INTO integer_division VALUES
    (1, 7, 2, 7, 7, 7, 7),
    (2, -7, 2, -7, -7, -7, -7),
    (3, 7, -2, 7, 7, 7, 7),
    (4, 1, 3, 1, 1, 1, 1),
    (5, NULL, 2, NULL, NULL, NULL, NULL);

-- Compare the native result with the DuckDB result for the same query.
SET duckdb.force_execution = false;
SELECT id, a / b AS int_int, s / b AS small_int, l / b AS big_int, b / l AS int_big, s / s AS small_small, a / 2 AS int_const
FROM integer_division ORDER BY id;

SET duckdb.force_execution = true;
SELECT id, a / b AS int_int, s / b AS small_int, l / b AS big_int, b / l AS int_big, s / s AS small_small, a / 2 AS int_const
FROM integer_division ORDER BY id;

-- The result has the same type as in Postgres
CREATE TEMP TABLE integer_division_types AS
SELECT a / b AS int_int, s / b AS small_int, l / b AS big_int, b / l AS int_big, s / s AS small_small
FROM integer_division;
SELECT attname, format_type(atttypid, atttypmod) FROM pg_attribute
WHERE attrelid = 'integer_division_types'::regclass AND attnum > 0 ORDER BY attnum;
DROP TABLE integer_division_types;

-- Operator precedence, nested divisions, and divisions of aggregates
SET duckdb.force_execution = false;
SELECT id, 1 + a / b * 3 AS precedence, a / b / 2 AS nested, a / (b / 2) AS nested_right, a % b AS modulo
FROM integer_division ORDER BY id;
SELECT sum(a) / count(*) AS sum_count, count(*) / 2 AS count_const, max(a) / min(b) AS max_min FROM integer_division;

SET duckdb.force_execution = true;
SELECT id, 1 + a / b * 3 AS precedence, a / b / 2 AS nested, a / (b / 2) AS nested_right, a % b AS modulo
FROM integer_division ORDER BY id;
SELECT sum(a) / count(*) AS sum_count, count(*) / 2 AS count_const, max(a) / min(b) AS max_min FROM integer_division;

-- Divisions outside of the result columns
SELECT id FROM integer_division WHERE a / b = 3 ORDER BY id;
SELECT a / b AS quotient, count(*) FROM integer_division GROUP BY a / b ORDER BY a / b;

-- Divisions with a non-integer operand are no integer divisions
SET duckdb.force_execution = false;
SELECT id, n / b AS numeric_int, a / n AS int_numeric, f / b AS float_int, a / f AS int_float, a / 2.0 AS int_numeric_const,
       a::float8 / b AS cast_float
FROM integer_division ORDER BY id;

SET duckdb.force_execution = true;
SELECT id, n / b AS numeric_int, a / n AS int_numeric, f / b AS float_int, a / f AS int_float, a / 2.0 AS int_numeric_const,
       a::float8 / b AS cast_float
FROM integer_division ORDER BY id;

-- Errors of the integer division are errors in DuckDB too
SELECT id, a / (b - 2) FROM integer_division ORDER BY id;
SELECT (-2147483648) / (b - 3) FROM integer_division WHERE id = 1;

-- DuckDB tables
CREATE TEMP TABLE integer_division_duckdb (a int, b bigint) USING duckdb;
INSERT INTO integer_division_duckdb VALUES (7, 2), (-7, 2);
SELECT a / b AS int_big, a / 2 AS int_const, a / 2.0 AS int_numeric_const FROM integer_division_duckdb ORDER BY a;
DROP TABLE integer_division_duckdb;

DROP TABLE integer_division;
