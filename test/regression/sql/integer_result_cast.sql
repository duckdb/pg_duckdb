-- Many functions that return an integer in Postgres return a BIGINT or an
-- UBIGINT in DuckDB. Postgres drops a cast of their result to integer while
-- parsing, because it has no effect there, so pg_duckdb has to add one.
CREATE TABLE integer_result (id int, a text, d date, arr int[], js json);
INSERT INTO integer_result VALUES
    (1, 'abc', '2024-01-31', '{1,2,3}', '[1,2]'),
    (2, 'é', '2024-02-29', '{4}', '[]'),
    (3, NULL, NULL, NULL, NULL);

-- Compare the native result with the DuckDB result for the same query. A
-- fallback to Postgres would show up as a warning.
SET duckdb.force_execution = false;
SELECT id, lpad('x', length(a), '*') AS lpad, lpad('x', CAST(length(a) AS integer), '*') AS lpad_cast,
       rpad('x', length(a) + 1, '*') AS rpad, lpad('x', coalesce(strpos(a, 'c'), 2), '*') AS lpad_strpos,
       lpad('x', position('c' in a), '*') AS lpad_position, chr(64 + length(a)) AS chr
FROM integer_result ORDER BY id;
SELECT id, d + length(a) AS date_plus, d - length(a) AS date_minus, d + cardinality(arr) AS date_cardinality,
       d + (d - '2024-01-01'::date) AS date_difference, make_date(2020, length(a), 1) AS make_date
FROM integer_result ORDER BY id;
SELECT id, cardinality(arr) - 5 AS cardinality, json_array_length(js) - 5 AS json_array_length,
       array_length(arr, 1) * -1 AS array_length, -length(a) AS negated, length(a) / 2 AS half
FROM integer_result ORDER BY id;
SELECT id, lpad('x', ntile(2) OVER (ORDER BY id), '*') AS ntile, lpad('x', ntile(2) OVER w, '*') AS ntile_named,
       lpad('x', max(length(a)) OVER w, '*') AS max_length
FROM integer_result WINDOW w AS (ORDER BY id DESC) ORDER BY id;
SELECT lpad('x', max(length(a)), '*') AS lpad_max FROM integer_result;
SELECT length(a), count(*) FROM integer_result GROUP BY length(a) HAVING length(a) > 0 ORDER BY length(a);
SELECT id, lpad('x', l, '*') AS subquery FROM (SELECT id, length(a) AS l FROM integer_result OFFSET 0) s
WHERE l = 3 ORDER BY id;

SET duckdb.force_execution = true;
SELECT id, lpad('x', length(a), '*') AS lpad, lpad('x', CAST(length(a) AS integer), '*') AS lpad_cast,
       rpad('x', length(a) + 1, '*') AS rpad, lpad('x', coalesce(strpos(a, 'c'), 2), '*') AS lpad_strpos,
       lpad('x', position('c' in a), '*') AS lpad_position, chr(64 + length(a)) AS chr
FROM integer_result ORDER BY id;
SELECT id, d + length(a) AS date_plus, d - length(a) AS date_minus, d + cardinality(arr) AS date_cardinality,
       d + (d - '2024-01-01'::date) AS date_difference, make_date(2020, length(a), 1) AS make_date
FROM integer_result ORDER BY id;
SELECT id, cardinality(arr) - 5 AS cardinality, json_array_length(js) - 5 AS json_array_length,
       array_length(arr, 1) * -1 AS array_length, -length(a) AS negated, length(a) / 2 AS half
FROM integer_result ORDER BY id;
SELECT id, lpad('x', ntile(2) OVER (ORDER BY id), '*') AS ntile, lpad('x', ntile(2) OVER w, '*') AS ntile_named,
       lpad('x', max(length(a)) OVER w, '*') AS max_length
FROM integer_result WINDOW w AS (ORDER BY id DESC) ORDER BY id;
SELECT lpad('x', max(length(a)), '*') AS lpad_max FROM integer_result;
SELECT length(a), count(*) FROM integer_result GROUP BY length(a) HAVING length(a) > 0 ORDER BY length(a);
SELECT id, lpad('x', l, '*') AS subquery FROM (SELECT id, length(a) AS l FROM integer_result OFFSET 0) s
WHERE l = 3 ORDER BY id;

-- Set-returning functions stay as they are, also in the FROM clause
SELECT id, g FROM integer_result, generate_series(1, 2) g WHERE id = 1 ORDER BY g;

-- DuckDB tables, where a fallback to Postgres is not possible
CREATE TEMP TABLE integer_result_duckdb (a text, d date, n int DEFAULT length('four')) USING duckdb;
INSERT INTO integer_result_duckdb (a, d) VALUES ('abc', '2024-01-31');
SELECT lpad('x', length(a)::integer, '*') AS lpad, d + length(a) AS date_plus, n FROM integer_result_duckdb;

-- New DuckDB tables get integer columns too
CREATE TEMP TABLE integer_result_types USING duckdb AS
SELECT length(a) AS length, d - d AS date_difference, array_agg(length(a)) AS lengths,
       ntile(2) OVER (ORDER BY a) AS ntile, row_number() OVER (ORDER BY a) AS row_number
FROM integer_result_duckdb GROUP BY a, d;
SELECT attname, format_type(atttypid, atttypmod) FROM pg_attribute
WHERE attrelid = 'integer_result_types'::regclass AND attnum > 0 ORDER BY attnum;

DROP TABLE integer_result_types;
DROP TABLE integer_result_duckdb;
DROP TABLE integer_result;
